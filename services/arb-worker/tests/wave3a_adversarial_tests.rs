//! Wave 3A 对抗性回归集成测试套件（`arb-worker`）：
//! 1. 常规执行池被并发驻留 Maker（睡眠 `3.2s`）100% 占满期间，注入 `ReduceOnlyExit` 逃生平仓信号在毫秒级（`< 100ms`）由物理独立的专职 Escape Actor 执行完成，零饥饿等待；
//! 2. WS 半开静默黑洞下本机单调租约 TTL 到期，自动触发撤单安全围栏且通过 `fenced_position_account_routing` 保留存量仓位子账户路由供 `<15%` 救命强平精准打向原持仓子账户，平净后自动释放；
//! 3. `kline_live` 全风控收口：伪造/过期/空密钥 HMAC、跨币对/跨所套用、缺失权威 `InstrumentSpec`、陈旧盘口（`> 5,000ms`）、过期经验成本表不短路、以及非 Binance 目标所资金费率隔离校验 100% Fail-Closed；
//! 4. `OrderDeliveryCertainty::Ambiguous` 返回后子账户在途敞口/保证金预扣与币对互斥锁保持跨周期冻结，直至权威查单确认终态才精确解冻并校准 `AccountPortfolio` 仓位；
//! 5. 控制面动态配置（`instance_params`、`subscription_governor`、`catalog_spec_overrides`、`target_worker_shards`）、Shadow/Paper 精度同源拦截及租约 `target_leverage` 按需幂等同步。

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tokio::sync::{watch, Notify};
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use uuid::Uuid;

use arb_config::{ExecutionMode, SystemConfig};
use arb_oms::dispatcher::ExecutionLane;
use arb_oms::positions::{HedgedPosition, PositionPersistHook, PositionStatus};
use arb_strategy::screening_lab::{
    kline_screening_code_fingerprint, KlineStrategyCandidate, KlineTimeframe, LabStrategyFamily,
    OhlcvCandle, StrategyParamSpec,
};
use arb_types::{
    decode_wire_v3_typed, encode_wire_v3_typed, AccountFeeOverride, AlgorithmId,
    ArbitrageOpportunity, CatalogSpecOverrideSync, CostBucketKey, CostObservation, CostTableOrigin,
    CostTableProvenance, DataFidelity, DenyReason, EmpiricalCostTable, ExchangeId, FeedSource,
    FundingRateTick, HydratedAccountBalance, InstrumentType, KlineLiveAdmissionSeal,
    LeasedAccountCredentials, LegExecutionResult, MakerOrderProgress, NodeRiskQuota,
    NotionalBucket, OpportunityIntentKind, OrderBookSnapshot, OrderDeliveryCertainty, OrderRequest,
    OrderType, PlacementPolicy, PlannedLeg, PriceLevel, Side, StrategyAssignmentLease,
    StrategyKind, SubscriptionGovernorSync, ValidationStore, VenueLatencyProbe,
    WorkerCommandSyncResponse, WorkerControlCommand, WorkerNodeStatus, WorkerRuntimeConfigSync,
};
use arb_venues::catalog::InstrumentSpec;
use arb_venues::execution::live::{CredentialVault, SubAccountCredential};
use arb_venues::execution::ExchangeExecutor;
use arb_venues::market::rtt_prober::ExchangeRttProber;
use arb_worker::agent::{
    apply_authenticated_full_sync, apply_control_plane_sync, parse_sync_response_metadata,
    run_ws_session_over_stream, WorkerAgentConfig,
};
use arb_worker::kline_live::{
    evaluate_kline_live_lease_with_bars, resolve_target_venue_funding_samples,
};
use arb_worker::node::{VenueLeverageSetter, WorkerExecutionNode, MAX_AMBIGUOUS_ESCROW_WAIT_MS};
use arb_worker::subscription::{DepthTier, PushSpeed};

fn make_l2_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    bid: Decimal,
    ask: Decimal,
    ts_ms: i64,
) -> OrderBookSnapshot {
    let step = ((ask - bid).abs() / dec!(2)).max(dec!(0.01));
    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids: (0..5i64)
            .map(|i| PriceLevel::new(bid - step * Decimal::from(i), dec!(500)))
            .collect(),
        asks: (0..5i64)
            .map(|i| PriceLevel::new(ask + step * Decimal::from(i), dec!(500)))
            .collect(),
        timestamp_ms: ts_ms,
        sequence: 10,
        source: FeedSource::LiveWs,
    }
}

/// 对抗性回归 1：常规执行池被并发驻留 Maker（睡眠 `3.2s`）100% 占满期间，
/// 注入 `ReduceOnlyExit` 逃生平仓信号必须在 `< 100ms` 毫秒级由物理独立的专职 Escape Actor 执行完成，零饥饿等待！
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn escape_reduce_only_executes_under_100ms_while_normal_pool_saturated_by_sleeping_makers() {
    struct MakerSaturationExecutor {
        parked_makers: AtomicUsize,
        target_parked: usize,
        all_parked_notify: Notify,
        escape_fills: AtomicUsize,
    }

    #[async_trait]
    impl ExchangeExecutor for MakerSaturationExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            if req.reduce_only || req.is_rollback {
                self.escape_fills.fetch_add(1, Ordering::SeqCst);
                return LegExecutionResult {
                    leg_index,
                    client_order_id: req.client_order_id,
                    exchange: req.exchange,
                    account_id: None,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: req.quantity,
                    avg_fill_price: req.limit_price.unwrap_or(dec!(100)),
                    fee_usd: dec!(0.02),
                    authoritative_fee_usd: None,
                    fee_in_base_qty: Decimal::ZERO,
                    quote_to_usd_fx: Some(Decimal::ONE),
                    success: true,
                    is_rollback: req.is_rollback,
                    certainty: OrderDeliveryCertainty::Confirmed,
                    exchange_order_id: Some("esc-fill-1".into()),
                    error: None,
                    latency_us: 200,
                    execution_microstructure: None,
                };
            }

            let cur = self.parked_makers.fetch_add(1, Ordering::SeqCst) + 1;
            if cur >= self.target_parked {
                self.all_parked_notify.notify_waiters();
            }
            // 模拟被动 Maker 在常规执行 Actor 中驻留等待 3.2 秒（2.8s ~ 3.5s 区间）
            tokio::time::sleep(Duration::from_millis(3_200)).await;
            self.parked_makers.fetch_sub(1, Ordering::SeqCst);
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                account_id: None,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: req.limit_price.unwrap_or(dec!(100)),
                fee_usd: dec!(0.02),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("maker-fill".into()),
                error: None,
                latency_us: 3_200_000,
                execution_microstructure: None,
            }
        }
    }

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.risk.cooldown_ms_per_route = 0;
    cfg.risk.max_order_notional_usd = dec!(50_000);
    cfg.risk.max_total_exposure_usd = dec!(500_000);
    let node = WorkerExecutionNode::from_system_config(cfg);
    let exec = Arc::new(MakerSaturationExecutor {
        parked_makers: AtomicUsize::new(0),
        target_parked: 8, // 占满全部 8 个常规常驻 Actor（远超旧架构 4 个 Actor 上限）
        all_parked_notify: Notify::new(),
        escape_fills: AtomicUsize::new(0),
    });
    node.install_custom_executor(exec.clone());

    let now_ms = Utc::now().timestamp_millis();
    let maker_symbols = [
        "BTC/USDT",
        "ETH/USDT",
        "SOL/USDT",
        "ARB/USDT",
        "DOGE/USDT",
        "AVAX/USDT",
        "LINK/USDT",
        "ADA/USDT",
        "XRP/USDT",
        "DOT/USDT",
    ];
    for sym in &maker_symbols {
        node.store.update_book(make_l2_book(
            ExchangeId::Binance,
            sym,
            InstrumentType::Perp,
            dec!(100.00),
            dec!(100.05),
            now_ms,
        ));
    }

    // 并发派发 10 笔驻留 Maker 开仓计划：8 笔占满全部常规 Actor 进入 3.2s 睡眠，其余排队在常规通道中
    let mut bg_handles = Vec::new();
    for sym in &maker_symbols {
        let n_clone = node.clone();
        let sym_str = (*sym).to_string();
        let opp = ArbitrageOpportunity {
            schema_version: arb_types::CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Dislocation,
            algorithm: AlgorithmId::QuantObiReversal,
            route_key: format!("quant_obi:{sym_str}:long:binance"),
            summary: format!("Sleeping maker {sym_str}"),
            raw_spread_bps: dec!(25),
            estimated_cost_bps: dec!(8),
            factor_score_bps: dec!(17),
            edge_estimate: None,
            notional_usd: dec!(100),
            annualized_yield_pct: None,
            legs: vec![PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: sym_str,
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(100.05),
                quantity: dec!(1.0),
                client_order_id: None,
                reduce_only: false,
            }],
            detected_at_ms: now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        bg_handles.push(tokio::spawn(async move {
            n_clone.dispatch_opportunity_and_wait(opp).await
        }));
    }

    // 等待全部 8 个常规 Actor 确认已被驻留睡眠任务 100% 占满
    tokio::time::timeout(Duration::from_secs(1), async {
        while exec.parked_makers.load(Ordering::SeqCst) < 8 {
            exec.all_parked_notify.notified().await;
        }
    })
    .await
    .expect("8 normal resident actors must be parked in 3.2s sleep");

    // 注入同在 BTC/USDT 上的 ReduceOnlyExit 逃生平仓信号，必须在 < 100ms 毫秒级穿透完成！
    let exit_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::FundingRate,
        algorithm: AlgorithmId::CrossPerpFundingArb,
        route_key: "flip_exit:BTC/USDT:binance".to_string(),
        summary: "Emergency ReduceOnlyExit while makers parked".to_string(),
        raw_spread_bps: dec!(0),
        estimated_cost_bps: dec!(5),
        factor_score_bps: dec!(0),
        edge_estimate: None,
        notional_usd: dec!(100),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Sell,
            expected_price: dec!(100.00),
            quantity: dec!(1.0),
            client_order_id: None,
            reduce_only: true,
        }],
        detected_at_ms: Utc::now().timestamp_millis(),
        intent_kind: OpportunityIntentKind::ReduceOnlyExit,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };

    let t0 = Instant::now();
    let ok = node.dispatch_opportunity_and_wait(exit_opp).await;
    let escape_latency = t0.elapsed();

    assert!(ok, "ReduceOnlyExit must be admitted and executed on dedicated escape lane");
    assert!(
        escape_latency < Duration::from_millis(100),
        "ReduceOnlyExit starved! Expected < 100ms on dedicated Escape Actor pool, got {:?}",
        escape_latency
    );
    assert_eq!(exec.escape_fills.load(Ordering::SeqCst), 1);
    assert_eq!(
        exec.parked_makers.load(Ordering::SeqCst),
        8,
        "EscapeReduceOnly completed while all 8 normal actors were still sleeping in 3.2s wait"
    );

    node.graceful_shutdown_drain(Duration::from_millis(200)).await;
    for h in bg_handles {
        h.abort();
    }
}

/// 对抗性回归 2：WS 半开静默黑洞下租约单调 TTL 到期，自动触发撤单围栏，
/// 且通过 `fenced_position_account_routing` 保留存量仓位子账户路由供 `<15%` 爆仓距离救命强平精准路由至原持仓子账户！
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_half_open_blackhole_monotonic_ttl_fences_orders_and_preserves_subaccount_routing_for_emergency_liq_shield()
{
    struct SubaccountSpyExecutor {
        vault: CredentialVault,
        cancel_all_calls: AtomicUsize,
        cancel_maker_calls: AtomicUsize,
        observed_exit_api_keys: Mutex<Vec<(ExchangeId, Option<String>, bool)>>,
    }

    #[async_trait]
    impl ExchangeExecutor for SubaccountSpyExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            let active_key = self
                .vault
                .active_credential_for(req.exchange)
                .map(|c| c.api_key);
            self.observed_exit_api_keys
                .lock()
                .push((req.exchange, active_key, req.reduce_only));
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                account_id: None,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: req.limit_price.unwrap_or(dec!(2000)),
                fee_usd: dec!(0.05),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: req.is_rollback,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some(format!("liq-shield-{leg_index}")),
                error: None,
                latency_us: 300,
                execution_microstructure: None,
            }
        }

        async fn cancel_maker_order(
            &self,
            _req: &OrderRequest,
            exchange_order_id: &str,
        ) -> Option<MakerOrderProgress> {
            self.cancel_maker_calls.fetch_add(1, Ordering::SeqCst);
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

        async fn cancel_all_open_orders(
            &self,
            _exchange_filter: Option<ExchangeId>,
            _symbol_filter: Option<&str>,
        ) -> usize {
            self.cancel_all_calls.fetch_add(1, Ordering::SeqCst);
            1
        }
    }

    let cluster_secret = "wave3a-blackhole-cluster-secret-32b";
    // 使用零网络内存全双工通道承载真实 WebSocket + Wire v3 协议流：完成首次 FullSync 后进入“半开静默黑洞”（保持连接打开但不回任何 ACK）
    let (client_io, server_io) = tokio::io::duplex(65_536);
    let first_conn_blackholed = Arc::new(AtomicBool::new(false));
    let blackhole_flag = Arc::clone(&first_conn_blackholed);

    let ws_server = tokio::spawn(async move {
        let mut ws = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        // 读取首帧 Wire v3 Register
        let Some(Ok(Message::Binary(reg_raw))) = ws.next().await else {
            return;
        };
        let reg_val = decode_wire_v3_typed::<Value>(&reg_raw).expect("valid Wire v3 register");
        assert_eq!(reg_val.payload["frame"], "register");

        let now_ms = Utc::now().timestamp_millis();
        let mut claimed = BTreeMap::new();
        claimed.insert("binance:ETH/USDT".to_string(), "bn-sub-alpha".to_string());
        claimed.insert(
            "hyperliquid:ETH/USDT".to_string(),
            "hl-sub-beta".to_string(),
        );

        let mut acct_creds = BTreeMap::new();
        acct_creds.insert(
            "bn-sub-alpha".to_string(),
            LeasedAccountCredentials {
                account_id: "bn-sub-alpha".to_string(),
                exchange: ExchangeId::Binance,
                is_testnet: false,
                api_key: "bn-sub-alpha-key".to_string(),
                api_secret: "bn-sub-alpha-sec".to_string(),
                passphrase: String::new(),
                clock_offset_ms: 0,
                privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
            },
        );
        acct_creds.insert(
            "hl-sub-beta".to_string(),
            LeasedAccountCredentials {
                account_id: "hl-sub-beta".to_string(),
                exchange: ExchangeId::Hyperliquid,
                is_testnet: false,
                api_key: "0x1111111111111111111111111111111111111111".to_string(),
                api_secret: "2222222222222222222222222222222222222222222222222222222222222222"
                    .to_string(),
                passphrase: String::new(),
                clock_offset_ms: 0,
                privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
            },
        );

        let sync = WorkerCommandSyncResponse {
            ok: true,
            node_id: "worker-tyo-bh".to_string(),
            status: WorkerNodeStatus::Online,
            config_version: 1,
            node_lease_epoch: 9,
            lease_expires_at_ms: now_ms + 1_100,
            lease_ttl_remaining_ms: 1_100, // 1.1s 本机单调 TTL
            drain_requested: false,
            risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
            assigned_leases: vec![StrategyAssignmentLease {
                instance_id: "inst-cross-funding".to_string(),
                strategy_name: "Cross Funding ETH".to_string(),
                archetype_key: "cross_perp_funding_arb".to_string(),
                stage_key: "production_live".to_string(),
                assigned_node_id: Some("worker-tyo-bh".to_string()),
                pinned_node_id: None,
                placement_policy: PlacementPolicy::LatencyAffinity,
                primary_venue_affinity: ExchangeId::Binance,
                lease_epoch: 9,
                lease_expires_at_ms: now_ms + 1_100,
                lease_ttl_remaining_ms: 1_100,
                symbols: vec!["ETH/USDT".to_string()],
                account_ids: vec!["bn-sub-alpha".to_string(), "hl-sub-beta".to_string()],
                allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Hyperliquid],
                symbol_routing_rules: Vec::new(),
                primary_exchange: None,
                target_exchanges: Vec::new(),
                depth_tier_key: "l2_top5".to_string(),
                min_net_spread_bps: dec!(5),
                order_notional_usd: dec!(500),
                allocated_capital_usd: dec!(5_000),
                enabled: true,
                max_loss_usd: dec!(200),
                remaining_loss_budget_usd: Some(dec!(200)),
                target_leverage: dec!(4),
                pause_new_orders: false,
                approved_model_hash: None,
                approved_cost_model_version: None,
                kline_live_seal: None,
                claimed_accounts: claimed,
            }],
            pending_sim_scenarios: Vec::new(),
            control_commands: Vec::new(),
            runtime_config: Some(WorkerRuntimeConfigSync {
                execution_mode: "paper".to_string(),
                feed_mode: "simulated".to_string(),
                account_credentials: acct_creds,
                ..Default::default()
            }),
        };

        let full_sync_frame = json!({
            "frame": "full_sync",
            "sync_digest": 101u64,
            "sync": serde_json::to_value(&sync).unwrap(),
        });
        let encoded = encode_wire_v3_typed(&full_sync_frame, 1, 0, now_ms).unwrap();
        let _ = ws.send(Message::Binary(encoded)).await;
        blackhole_flag.store(true, Ordering::SeqCst);

        // 半开静默黑洞：保持 TCP/WS 连接打开 10 秒，吞掉所有上行帧，绝不回复任何 DeltaAck，也不发送 Close！
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(500), ws.next()).await {
                Ok(Some(Ok(_))) => continue,
                Ok(None) | Ok(Some(Err(_))) => break,
                Err(_) => continue,
            }
        }
    });

    let mut sys_cfg = SystemConfig::paper_sandbox_default();
    // 配置不同的主账户默认密钥，用于严格证明强平单绝未回退打向默认主账户
    let node = WorkerExecutionNode::from_system_config({
        sys_cfg.execution_mode = ExecutionMode::Paper;
        sys_cfg
    });
    node.credential_vault
        .update(arb_venues::execution::live::UpdateCredentialsPayload {
            binance_key: Some("MAIN-DEFAULT-BN-KEY".into()),
            binance_secret: Some("MAIN-DEFAULT-BN-SEC".into()),
            hyperliquid_key: Some("0x9999999999999999999999999999999999999999".into()),
            hyperliquid_secret: Some(
                "8888888888888888888888888888888888888888888888888888888888888888".into(),
            ),
            ..Default::default()
        });
    let spy_exec = Arc::new(SubaccountSpyExecutor {
        vault: node.credential_vault.clone(),
        cancel_all_calls: AtomicUsize::new(0),
        cancel_maker_calls: AtomicUsize::new(0),
        observed_exit_api_keys: Mutex::new(Vec::new()),
    });
    node.install_custom_executor(spy_exec.clone());

    let (sd_tx, mut sd_rx) = watch::channel(false);
    let rtt_prober = ExchangeRttProber::new(vec![VenueLatencyProbe {
        exchange: ExchangeId::Binance,
        rtt_ms: 2,
    }]);
    let agent_cfg = WorkerAgentConfig {
        node_id: "worker-tyo-bh".to_string(),
        hostname: "tyo-host".to_string(),
        region: "ap-northeast-1".to_string(),
        zone: "tyo-az1".to_string(),
        listen_addr: "127.0.0.1:19091".to_string(),
        control_url: "http://127.0.0.1:18080".to_string(),
        cluster_secret: cluster_secret.to_string(),
        worker_shards: 4,
        tags: vec!["perp".into()],
    };
    let node_for_ws = node.clone();
    let agent_handle = tokio::spawn(async move {
        let client_ws = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        run_ws_session_over_stream(
            client_ws,
            &agent_cfg,
            &node_for_ws,
            &rtt_prober,
            &mut sd_rx,
        )
        .await;
    });

    // 等待 WS 首帧注册成功解封
    tokio::time::timeout(Duration::from_secs(3), async {
        while node.fencer.current_epoch() != 9 || node.is_new_entries_paused() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Worker must register over Wire v3 WS and unpause");

    // 1) 登记一笔活跃驻留 Maker 挂单至 OrderFsmRegistry（模拟在交易所挂单）
    let now_reg = Utc::now().timestamp_millis();
    node.coordinator.order_fsm().register_pending_order(
        "bn-sub-alpha",
        &OrderRequest {
            client_order_id: "resting-maker-bh-01".to_string(),
            exchange: ExchangeId::Binance,
            symbol: "ETH/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::PostOnly,
            quantity: dec!(0.5),
            limit_price: Some(dec!(2000)),
            decision_expected_price: Some(dec!(2000)),
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        },
        now_reg,
    );
    let _ = node.coordinator.order_fsm().apply_update_input(
        "resting-maker-bh-01",
        arb_oms::order_fsm::OrderFsmUpdateInput {
            exchange_order_id: Some("ex-ord-bh-01"),
            next_state: arb_oms::order_fsm::OrderLifecycleState::Open,
            reported_cum_filled: Decimal::ZERO,
            reported_avg_px: Decimal::ZERO,
            reported_cum_fee_usd: Decimal::ZERO,
            event_ts_ms: now_reg,
        },
    );

    // 2) 登记一笔存量跨所双永续对冲持仓（故意将 pos.scoped_accounts 留空，验证完全依赖 fenced_position_account_routing 找回原持仓子账户！）
    struct SeedHedgedPositionHook(Mutex<Vec<HedgedPosition>>);
    impl PositionPersistHook for SeedHedgedPositionHook {
        fn load_positions(&self, _limit: usize) -> anyhow::Result<Vec<HedgedPosition>> {
            Ok(self.0.lock().clone())
        }
        fn upsert_position(&self, pos: &HedgedPosition) -> anyhow::Result<()> {
            let mut guard = self.0.lock();
            if let Some(existing) = guard.iter_mut().find(|p| p.id == pos.id) {
                *existing = pos.clone();
            } else {
                guard.push(pos.clone());
            }
            Ok(())
        }
    }

    let pos_id = Uuid::new_v4();
    let seeded_pos = HedgedPosition {
        opening_strategy_ids: vec!["inst-cross-funding".to_string()],
        scoped_accounts: BTreeMap::new(), // 模拟重启对账水合后持仓自身未带 scoped_accounts
        id: pos_id,
        exchange: ExchangeId::Binance,
        short_exchange: Some(ExchangeId::Hyperliquid),
        long_instrument: InstrumentType::Perp,
        position_archetype: "cross_perp_funding".to_string(),
        algorithm: AlgorithmId::CrossPerpFundingArb,
        exit_plan: None,
        target_exit_basis_bps: None,
        symbol: "ETH/USDT".to_string(),
        status: PositionStatus::Open,
        base_qty: dec!(1.0),
        notional_usd: dec!(2000),
        entry_spot_price: dec!(2000),
        entry_perp_price: dec!(2000),
        entry_basis_bps: Decimal::ZERO,
        current_spot_price: dec!(2000),
        current_perp_price: dec!(2000),
        current_basis_bps: Decimal::ZERO,
        current_apr_pct: dec!(35),
        leverage: dec!(10), // 10x 杠杆，价格暴涨 > 8.6% 时空腿 distance_to_liq_pct < 15%
        margin_ratio_pct: dec!(18.5),
        distance_to_liq_pct: dec!(9.0),
        adl_lights: 2,
        breakeven_days: dec!(1.1),
        funding_interval_hours: 8,
        unrealized_basis_pnl_usd: Decimal::ZERO,
        accrued_funding_usd: Decimal::ZERO,
        funding_settlements_count: 0,
        last_settled_funding_ts_by_venue: BTreeMap::new(),
        last_authoritative_cum_funding_usd: None,
        pending_exit_legs: Vec::new(),
        pending_exit_sent_at_ms: None,
        total_fees_usd: dec!(1.0),
        net_pnl_usd: dec!(-1.0),
        pnl_attribution: arb_types::PnlAttributionBreakdown::default(),
        opened_at_ms: now_reg - 10_000,
        closed_at_ms: None,
        close_reason: None,
    };
    node.position_mgr
        .attach_persist_hook(Arc::new(SeedHedgedPositionHook(Mutex::new(vec![
            seeded_pos,
        ]))));

    // 3) 服务端处于半开静默黑洞（不断连），等待 1.1s 单调 TTL 到期 + ws_stream.rs 1s 单调围栏巡检触发！
    tokio::time::timeout(Duration::from_millis(3_200), async {
        while node.fencer.is_lease_valid_now()
            || !node.is_new_entries_paused()
            || (spy_exec.cancel_maker_calls.load(Ordering::SeqCst) == 0
                && spy_exec.cancel_all_calls.load(Ordering::SeqCst) == 0)
        {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("WS steady-state loop MUST autonomously fence and cancel resting makers upon monotonic TTL expiry without waiting for TCP error");

    assert!(first_conn_blackholed.load(Ordering::SeqCst));
    assert!(node.is_new_entries_paused());
    assert!(node.are_escape_exits_allowed());
    assert!(
        spy_exec.cancel_maker_calls.load(Ordering::SeqCst) >= 1
            || spy_exec.cancel_all_calls.load(Ordering::SeqCst) >= 1,
        "Resting maker order MUST be canceled immediately upon monotonic TTL fence"
    );

    // 4) 验证 leased_instances 已被围栏清空，但 fenced_position_account_routing 依然精准保留原持仓子账户映射！
    assert_eq!(
        node.fenced_account_for_position(
            Some("inst-cross-funding"),
            ExchangeId::Binance,
            "ETH/USDT"
        ),
        Some("bn-sub-alpha".to_string())
    );
    assert_eq!(
        node.fenced_account_for_position(
            Some("inst-cross-funding"),
            ExchangeId::Hyperliquid,
            "ETH/USDT"
        ),
        Some("hl-sub-beta".to_string())
    );

    // 5) 注入剧烈上涨行情使 Hyperliquid 10x 空腿爆仓距离跌破 < 15%（2000 -> 2180，距离 10x 强平线 ~2190 仅 ~0.5% < 15%），触发救命只减仓强平！
    let liq_ts = Utc::now().timestamp_millis();
    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        dec!(0.9999),
        dec!(1.0001),
        liq_ts,
    ));
    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Perp,
        dec!(2179),
        dec!(2181),
        liq_ts,
    ));
    node.store.update_book(make_l2_book(
        ExchangeId::Hyperliquid,
        "ETH/USDT",
        InstrumentType::Perp,
        dec!(2179),
        dec!(2181),
        liq_ts,
    ));

    node.evaluate_and_execute_lifecycle_exits().await;

    assert_eq!(
        node.position_mgr.open_count(),
        0,
        "<15% emergency margin shield exit must close hedged position even while lease is fenced"
    );
    let captured_keys = spy_exec.observed_exit_api_keys.lock().clone();
    assert_eq!(captured_keys.len(), 2);
    assert!(
        captured_keys.iter().any(|(ex, k, ro)| {
            *ex == ExchangeId::Binance && k.as_deref() == Some("bn-sub-alpha-key") && *ro
        }),
        "Binance leg MUST route to original subaccount 'bn-sub-alpha-key' instead of main default, got {:?}",
        captured_keys
    );
    assert!(
        captured_keys.iter().any(|(ex, k, ro)| {
            *ex == ExchangeId::Hyperliquid
                && k.as_deref() == Some("0x1111111111111111111111111111111111111111")
                && *ro
        }),
        "Hyperliquid leg MUST route to original subaccount 'hl-sub-beta' instead of main default, got {:?}",
        captured_keys
    );

    // 6) 持仓彻底平净后，fenced_position_account_routing 自动释放归零！
    assert_eq!(
        node.fenced_account_for_position(
            Some("inst-cross-funding"),
            ExchangeId::Binance,
            "ETH/USDT"
        ),
        None
    );

    let _ = sd_tx.send(true);
    let _ = agent_handle.await;
    ws_server.abort();
}

/// 对抗性回归 3：`kline_live` 全风控收口（伪造/过期/空密钥 HMAC、跨币对套用、缺失权威 `InstrumentSpec`、
/// `> 5,000ms` 陈旧盘口、过期经验成本表不短路、以及非 Binance 目标所资金费率隔离校验 100% 生效）。
#[tokio::test]
async fn kline_live_enforces_hmac_seal_venue_native_funding_5s_book_catalog_spec_and_cost_table() {
    struct CaptureKlineExec {
        orders: Mutex<Vec<OrderRequest>>,
    }

    #[async_trait]
    impl ExchangeExecutor for CaptureKlineExec {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            self.orders.lock().push(req.clone());
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                exchange: req.exchange,
                account_id: None,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: req.limit_price.unwrap_or(dec!(100)),
                fee_usd: dec!(0.04),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("kline-okx-1".into()),
                error: None,
                latency_us: 250,
                execution_microstructure: None,
            }
        }
    }

    let secret = "wave3a-kline-hmac-cluster-secret-key";
    let now_ms = Utc::now().timestamp_millis();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = ExecutionMode::Live;
    cfg.risk.max_book_staleness_ms = 15_000; // 故意把全局盘口阈值放宽到 15s，验证 kline_live 仍强制锁死 5,000ms！
    let node = WorkerExecutionNode::from_system_config(cfg);
    struct NoopOkxLeverageSetter;
    #[async_trait]
    impl VenueLeverageSetter for NoopOkxLeverageSetter {
        async fn set_target_leverage(
            &self,
            _base_url: &str,
            _cred: &SubAccountCredential,
            _exchange: ExchangeId,
            _symbol: &str,
            _target: Decimal,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    let cap_exec = Arc::new(CaptureKlineExec {
        orders: Mutex::new(Vec::new()),
    });
    node.install_custom_executor(cap_exec.clone());
    node.install_custom_leverage_setter(Arc::new(NoopOkxLeverageSetter));
    node.fencer.acquire_or_renew_monotonic(1, 60_000);
    node.set_new_entries_paused(false);

    // 水合 OKX 子账户实盘保证金与合约授权（Live 模式零假钱）
    node.portfolio
        .replace_account_perp_collateral("okx-sub1", ExchangeId::Okx, dec!(5_000));
    node.portfolio
        .replace_account_perp_positions("okx-sub1", ExchangeId::Okx, HashMap::new());
    node.credential_vault.sync_sub_accounts(HashMap::from([(
        "okx-sub1".to_string(),
        arb_venues::execution::live::SubAccountCredential {
            account_id: "okx-sub1".to_string(),
            exchange: ExchangeId::Okx,
            is_testnet: false,
            api_key: "okx-k".into(),
            api_secret: "okx-s".into(),
            passphrase: "okx-p".into(),
            clock_offset_ms: 0,
        },
    )]));

    // 构造需要真实资金费率驱动的 FundingCarryTrend 候选策略（目标交易所：OKX，币对：SOL/USDT）
    let cand = KlineStrategyCandidate {
        strategy_id: "cand-okx-funding-carry".to_string(),
        title_zh: "OKX 费率趋势共振".to_string(),
        family: LabStrategyFamily::FundingCarryTrend,
        symbols: vec!["SOL/USDT".to_string()],
        timeframe: KlineTimeframe::H1,
        params: StrategyParamSpec::FundingCarryTrend {
            ma_bars: 8,
            trend_ema: 10,
            max_abs_hourly_rate: dec!(0.005),
            sl_atr: dec!(2.0),
        },
    };
    let cand_json = serde_json::to_string(&cand).unwrap();
    let params_sha = cand.compute_params_sha256();
    let code_sha = kline_screening_code_fingerprint();

    // 构造 40 根稳步上涨的已闭合 1h K 线（触发顺势做多信号，最新收盘在 now_ms - 5_000）
    let tf_ms = 3_600_000i64;
    let base_close_ms = now_ms - 5_000;
    let bars: Vec<OhlcvCandle> = (0..40i64)
        .map(|idx| {
            let rev = 39 - idx;
            let close_ts = base_close_ms - rev * tf_ms;
            let open_ts = close_ts - tf_ms + 1;
            let px = dec!(80.0) + Decimal::from(idx) * dec!(0.5);
            OhlcvCandle {
                open_ts_ms: open_ts,
                close_ts_ms: close_ts,
                open: px - dec!(0.2),
                high: px + dec!(0.4),
                low: px - dec!(0.4),
                close: px,
                volume_base: dec!(10_000),
                volume_quote: dec!(1_000_000),
            }
        })
        .collect();

    let mk_signed_seal = |inst_id: &str, venue: ExchangeId, sym: &str, valid_until_ms: i64| {
        let mut s = KlineLiveAdmissionSeal {
            source_strategy_id: cand.strategy_id.clone(),
            family_key: cand.family.as_key().to_string(),
            timeframe: cand.timeframe.as_str().to_string(),
            venue,
            symbol: sym.to_string(),
            candidate_json: cand_json.clone(),
            kline_code_sha256: code_sha.clone(),
            kline_params_sha256: params_sha.clone(),
            screening_run_id: "run-wave3a-01".to_string(),
            gates_passed: 6,
            passed_all_six: true,
            oos_net_return_pct: dec!(18.0),
            oos_max_drawdown_pct: dec!(4.5),
            oos_sharpe: dec!(2.4),
            oos_trades: 30,
            max_notional_usd: dec!(200),
            anchor_bar_close_ms: base_close_ms - tf_ms,
            sealed_at_ms: now_ms - 60_000,
            valid_until_ms,
            server_seal_hmac: String::new(),
        };
        s.sign_hmac_sha256(inst_id, secret);
        s
    };

    let inst_id = "inst-kline-okx-sol";
    let valid_seal = mk_signed_seal(inst_id, ExchangeId::Okx, "SOL/USDT", now_ms + 3_600_000);
    let mut claimed = BTreeMap::new();
    claimed.insert("okx:SOL/USDT".to_string(), "okx-sub1".to_string());

    let mk_lease = |seal: KlineLiveAdmissionSeal, cost_ver: Option<&str>| StrategyAssignmentLease {
        instance_id: inst_id.to_string(),
        strategy_name: "OKX Kline Funding Carry".to_string(),
        archetype_key: "quant_mtf_trend_trailing".to_string(),
        stage_key: "canary_live".to_string(),
        assigned_node_id: Some("w-01".to_string()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Okx,
        lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        symbols: vec!["SOL/USDT".to_string()],
        account_ids: vec!["okx-sub1".to_string()],
        allowed_exchanges: vec![ExchangeId::Okx],
        symbol_routing_rules: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        depth_tier_key: "l2_top5".to_string(),
        min_net_spread_bps: dec!(5.0),
        order_notional_usd: dec!(100.0),
        allocated_capital_usd: dec!(2_000.0),
        enabled: true,
        max_loss_usd: dec!(100),
        remaining_loss_budget_usd: Some(dec!(100)),
        target_leverage: dec!(3),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: cost_ver.map(str::to_string),
        kline_live_seal: Some(seal),
        claimed_accounts: claimed.clone(),
    };

    // (A) cluster_secret 缺失（空字符串）-> 严格 Fail-Closed！
    node.set_cluster_secret("");
    let lease_ok = mk_lease(valid_seal.clone(), None);
    assert!(
        evaluate_kline_live_lease_with_bars(&node, None, &lease_ok, &valid_seal, &bars, None, now_ms)
            .await
            .is_err(),
        "Missing cluster_secret MUST Fail-Closed"
    );

    // 设置正确集群密钥，继续测伪造与过期 HMAC
    node.set_cluster_secret(secret);

    // (B) 伪造 HMAC 签名 -> Fail-Closed！
    let mut forged_seal = valid_seal.clone();
    forged_seal.server_seal_hmac =
        "hmac-sha256:0000000000000000000000000000000000000000000000000000000000000000".into();
    let lease_forged = mk_lease(forged_seal.clone(), None);
    assert!(
        evaluate_kline_live_lease_with_bars(
            &node,
            None,
            &lease_forged,
            &forged_seal,
            &bars,
            None,
            now_ms
        )
        .await
        .is_err(),
        "Forged HMAC seal MUST Fail-Closed"
    );

    // (C) 过期封条 (valid_until_ms <= now_ms) -> Fail-Closed！
    let expired_seal = mk_signed_seal(inst_id, ExchangeId::Okx, "SOL/USDT", now_ms);
    let lease_expired = mk_lease(expired_seal.clone(), None);
    assert!(
        evaluate_kline_live_lease_with_bars(
            &node,
            None,
            &lease_expired,
            &expired_seal,
            &bars,
            None,
            now_ms
        )
        .await
        .is_err(),
        "Expired KlineLiveAdmissionSeal MUST Fail-Closed"
    );

    // (D) 跨币对 / 跨交易所套用封条（把签给 Binance BTC/USDT 的封条篡改指向 OKX SOL/USDT 而不重签）-> Fail-Closed！
    let mut cross_symbol_seal = mk_signed_seal(inst_id, ExchangeId::Binance, "BTC/USDT", now_ms + 3_600_000);
    cross_symbol_seal.venue = ExchangeId::Okx;
    cross_symbol_seal.symbol = "SOL/USDT".to_string();
    let lease_cross = mk_lease(cross_symbol_seal.clone(), None);
    assert!(
        evaluate_kline_live_lease_with_bars(
            &node,
            None,
            &lease_cross,
            &cross_symbol_seal,
            &bars,
            None,
            now_ms
        )
        .await
        .is_err(),
        "Cross-venue/cross-symbol seal replay MUST Fail-Closed"
    );

    // (E) 非 Binance 目标所（OKX）资金费率严格隔离校验：
    // 故意在 MarketStore 注入新鲜的 Binance SOL/USDT 资金费率，但 OKX 自身无资金费率 -> 必须 100% Fail-Closed！
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(-0.0005), // 多头吃息有利费率，但属于 Binance 而非目标执行所 OKX！
        mark_price: dec!(100.0),
        index_price: dec!(100.0),
        next_funding_time_ms: now_ms + 3_600_000,
        timestamp_ms: now_ms - 1_000,
        source: FeedSource::LiveWs,
    });
    assert!(
        resolve_target_venue_funding_samples(
            &node,
            None,
            ExchangeId::Okx,
            "SOL/USDT",
            &bars,
            now_ms
        )
        .await
        .is_err(),
        "OKX kline signal MUST NOT borrow Binance funding rate; missing OKX funding must Fail-Closed"
    );
    assert!(
        evaluate_kline_live_lease_with_bars(&node, None, &lease_ok, &valid_seal, &bars, None, now_ms)
            .await
            .is_err()
    );

    // 注入 OKX 自身的陈旧资金费率（30 分钟前 > 15m 阈值）-> 依然 Fail-Closed！
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Okx,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(-0.0004),
        mark_price: dec!(100.0),
        index_price: dec!(100.0),
        next_funding_time_ms: now_ms + 3_600_000,
        timestamp_ms: now_ms - 1_800_000,
        source: FeedSource::LiveWs,
    });
    assert!(
        resolve_target_venue_funding_samples(
            &node,
            None,
            ExchangeId::Okx,
            "SOL/USDT",
            &bars,
            now_ms
        )
        .await
        .is_err(),
        "Stale target-venue funding rate MUST Fail-Closed"
    );

    // 注入 OKX 自身的新鲜资金费率
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Okx,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(-0.0004),
        mark_price: dec!(100.0),
        index_price: dec!(100.0),
        next_funding_time_ms: now_ms + 3_600_000,
        timestamp_ms: now_ms - 500,
        source: FeedSource::LiveWs,
    });

    // (F) 目标盘口超过 5,000ms 陈旧度（age = 5,500ms，尽管全局 max_book_staleness_ms = 15,000ms）-> Fail-Closed！
    node.store.update_book(make_l2_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(99.95),
        dec!(100.03),
        now_ms - 5_500,
    ));
    assert!(
        evaluate_kline_live_lease_with_bars(&node, None, &lease_ok, &valid_seal, &bars, None, now_ms)
            .await
            .is_err(),
        "Orderbook older than 5,000ms MUST Fail-Closed for kline_live"
    );

    // (G) 缺失权威 InstrumentSpec 必须 Fail-Closed（严禁硬编码 .round_dp(6) 兜底猜测！）
    let unlisted_sym = "WAVE3AUNLISTED/USDT";
    assert!(
        node.catalog
            .get(ExchangeId::Okx, unlisted_sym, InstrumentType::Perp)
            .is_none()
    );
    let mut unlisted_cand = cand.clone();
    unlisted_cand.symbols = vec![unlisted_sym.to_string()];
    let mut unlisted_seal = mk_signed_seal(inst_id, ExchangeId::Okx, unlisted_sym, now_ms + 3_600_000);
    unlisted_seal.candidate_json = serde_json::to_string(&unlisted_cand).unwrap();
    unlisted_seal.kline_params_sha256 = unlisted_cand.compute_params_sha256();
    unlisted_seal.sign_hmac_sha256(inst_id, secret);
    let mut lease_unlisted = mk_lease(unlisted_seal.clone(), None);
    lease_unlisted.symbols = vec![unlisted_sym.to_string()];
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Okx,
        symbol: unlisted_sym.to_string(),
        funding_rate: dec!(-0.0004),
        mark_price: dec!(100.0),
        index_price: dec!(100.0),
        next_funding_time_ms: now_ms + 3_600_000,
        timestamp_ms: now_ms - 500,
        source: FeedSource::LiveWs,
    });
    node.store.update_book(make_l2_book(
        ExchangeId::Okx,
        unlisted_sym,
        InstrumentType::Perp,
        dec!(99.95),
        dec!(100.03),
        now_ms - 1_000,
    ));
    assert!(
        evaluate_kline_live_lease_with_bars(
            &node,
            None,
            &lease_unlisted,
            &unlisted_seal,
            &bars,
            None,
            now_ms
        )
        .await
        .is_err(),
        "Missing authoritative InstrumentSpec in InstrumentCatalog MUST Fail-Closed (no hardcoded .round_dp(6) fallback)"
    );

    // 刷新 SOL/USDT 盘口为 1,000ms 新鲜多档 L2 并注册自定义权威规格（qty_step=1 张, contract_multiplier=0.2 SOL）
    node.store.update_book(make_l2_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(99.95),
        dec!(100.03),
        now_ms - 1_000,
    ));

    // 注册 OKX SOL/USDT Perp 权威规格：qty_step=1 张, contract_multiplier=0.2 SOL (即步长 0.2 SOL), price_tick=0.05, min_qty=2 张 (0.4 SOL), min_notional=$20
    node.catalog.upsert_spec(InstrumentSpec {
        exchange: ExchangeId::Okx,
        symbol: "SOL/USDT".to_string(),
        instrument: InstrumentType::Perp,
        base_asset: "SOL".to_string(),
        quote_asset: "USDT".to_string(),
        price_tick: dec!(0.05),
        qty_step: dec!(1),
        min_qty: dec!(2),
        min_notional_usd: dec!(20),
        contract_multiplier: dec!(0.2),
        funding_interval_hours: 8,
        deposit_enabled: true,
        withdraw_enabled: true,
        quote_deposit_enabled: true,
        quote_withdraw_enabled: true,
    });

    // (H) 经验成本表硬门禁（零软跳过、零裸版本号放行、零缺失分桶放行、ConservativePublicPrior 强约束）：
    let mk_signed_cost_table = |ver: &str,
                                valid_until_ms: i64,
                                sym: &str,
                                origin: CostTableOrigin,
                                buckets: &[NotionalBucket]| {
        let mut obs = Vec::new();
        for &bucket in buckets {
            for side in [Side::Buy, Side::Sell] {
                for i in 0..25i64 {
                    obs.push(CostObservation {
                        key: CostBucketKey::new(
                            ExchangeId::Okx,
                            sym,
                            InstrumentType::Perp,
                            side,
                            OrderType::IocLimit,
                            bucket,
                        ),
                        timestamp_ms: now_ms - 10_000 + i * 10,
                        explicit_fee_bps: dec!(5.0),
                        half_spread_bps: dec!(2.0),
                        vwap_impact_bps: dec!(1.0),
                        realization_slippage_bps: dec!(0.5),
                        fx_drag_bps: Decimal::ZERO,
                    });
                }
            }
        }
        let mut tbl = EmpiricalCostTable::from_observations(ver, valid_until_ms, 20, &obs);
        tbl.provenance = Some(CostTableProvenance {
            origin,
            harvest_run_id: Uuid::new_v4(),
            source_execution_count: obs.len() as u64,
            source_execution_ids_sha256: format!("sha256:{}", "a".repeat(64)),
            harvested_at_ms: now_ms - 5_000,
            conservative_multiplier: if origin == CostTableOrigin::ConservativePublicPrior {
                dec!(1.60)
            } else {
                Decimal::ONE
            },
            source_dataset_fidelity: Some(DataFidelity::RawL2),
            dataset_capture_chain_hmac: Some(format!("hmac-sha256:{}", "b".repeat(64))),
            server_seal_hmac: format!("hmac-sha256:{}", "c".repeat(64)),
        });
        tbl
    };

    let probe_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantMtfTrendTrailing,
        route_key: format!("kline_oms:{inst_id}:okx:1h:SOL/USDT"),
        summary: "probe".into(),
        raw_spread_bps: dec!(70),
        estimated_cost_bps: dec!(12),
        factor_score_bps: dec!(58),
        edge_estimate: None,
        notional_usd: dec!(100),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Okx,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(100.05),
            quantity: dec!(0.8),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };

    // H1: 空 ValidationStore（且无 approved_cost_model_version 或有版本号）-> 100% StaleCost 拒单！
    node.sync_validation_store(ValidationStore::new());
    let lease_no_cost_ver = mk_lease(valid_seal.clone(), None);
    assert_eq!(
        node.check_live_entry_admission(&probe_opp, Some(&vec![lease_no_cost_ver]), now_ms),
        Err(DenyReason::StaleCost),
        "Empty ValidationStore / None cost_model_version MUST Fail-Closed with StaleCost"
    );

    // H2: 仅有裸版本号（register_cost_model_version）但无真实 EmpiricalCostTable 分桶表 -> 100% StaleCost 拒单！
    let mut vs_bare = ValidationStore::new();
    vs_bare.register_cost_model_version("bare_only_v1", now_ms + 60_000);
    node.sync_validation_store(vs_bare);
    let lease_bare_ver = mk_lease(valid_seal.clone(), Some("bare_only_v1"));
    assert_eq!(
        node.check_live_entry_admission(&probe_opp, Some(&vec![lease_bare_ver]), now_ms),
        Err(DenyReason::StaleCost),
        "Bare cost_model_version without EmpiricalCostTable MUST Fail-Closed with StaleCost"
    );

    // H3: 过期成本表、缺失 SOL/USDT 分桶的成本表、以及 ConservativePublicPrior 越级/超额 -> 100% 拒单！
    let mut vs = ValidationStore::new();
    vs.register_cost_table(mk_signed_cost_table(
        "expired_cost_v1",
        now_ms - 1,
        "SOL/USDT",
        CostTableOrigin::LiveExecutionHarvest,
        &[NotionalBucket::Micro25, NotionalBucket::Small100],
    ))
    .unwrap();
    vs.register_cost_table(mk_signed_cost_table(
        "btc_only_cost_v1",
        now_ms + 60_000,
        "BTC/USDT",
        CostTableOrigin::LiveExecutionHarvest,
        &[NotionalBucket::Micro25, NotionalBucket::Small100],
    ))
    .unwrap();
    vs.register_cost_table(mk_signed_cost_table(
        "public_prior_v1",
        now_ms + 60_000,
        "SOL/USDT",
        CostTableOrigin::ConservativePublicPrior,
        &[NotionalBucket::Micro25, NotionalBucket::Small100],
    ))
    .unwrap();
    vs.register_cost_table(mk_signed_cost_table(
        "fresh_cost_v2",
        now_ms + 60_000,
        "SOL/USDT",
        CostTableOrigin::LiveExecutionHarvest,
        &[NotionalBucket::Micro25, NotionalBucket::Small100],
    ))
    .unwrap();
    node.sync_validation_store(vs);

    let lease_stale_cost = mk_lease(valid_seal.clone(), Some("expired_cost_v1"));
    assert_eq!(
        node.check_live_entry_admission(&probe_opp, Some(&vec![lease_stale_cost]), now_ms),
        Err(DenyReason::StaleCost),
        "Expired EmpiricalCostTable MUST Fail-Closed with StaleCost"
    );

    let lease_missing_bucket = mk_lease(valid_seal.clone(), Some("btc_only_cost_v1"));
    assert_eq!(
        node.check_live_entry_admission(&probe_opp, Some(&vec![lease_missing_bucket]), now_ms),
        Err(DenyReason::StaleCost),
        "EmpiricalCostTable missing target SOL/USDT bucket MUST Fail-Closed (zero 0-bps fallback)"
    );

    let mut lease_prior_prod = mk_lease(valid_seal.clone(), Some("public_prior_v1"));
    lease_prior_prod.stage_key = "production_live".to_string();
    assert_eq!(
        node.check_live_entry_admission(&probe_opp, Some(&vec![lease_prior_prod]), now_ms),
        Err(DenyReason::StageNotPermitted),
        "ConservativePublicPrior MUST be blocked in production_live"
    );
    assert!(cap_exec.orders.lock().is_empty());

    // (I) 正向全合规路径：有效成本版本 + 合法 HMAC + OKX 自身新鲜资金费率 + 1s 盘口 + 权威 InstrumentSpec -> 精准对齐步长/Tick 并通过 RiskEngine 成交！
    let lease_fresh_cost = mk_lease(valid_seal.clone(), Some("fresh_cost_v2"));
    node.set_leased_instances(vec![lease_fresh_cost.clone()]);
    node.sync_lease_claimed_accounts(HashMap::from([(
        inst_id.to_string(),
        HashMap::from([("okx:SOL/USDT".to_string(), "okx-sub1".to_string())]),
    )]));
    // 授予实盘永续开仓合约白名单
    let mut sync_resp = WorkerCommandSyncResponse {
        ok: true,
        node_id: "w-01".into(),
        status: WorkerNodeStatus::Online,
        config_version: 2,
        node_lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![lease_fresh_cost.clone()],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "live".into(),
            feed_mode: "simulated".into(),
            hydrated_accounts: vec![HydratedAccountBalance {
                account_id: "okx-sub1".into(),
                exchange: ExchangeId::Okx,
                spot_balances: BTreeMap::new(),
                perp_collateral_usd: dec!(5_000),
                perp_wallet_balance_usd: None,
                perp_equity_usd: None,
                perp_positions: BTreeMap::new(),
                perp_entry_prices: BTreeMap::new(),
                perp_used_margins_usd: BTreeMap::new(),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: now_ms,
            }],
            verified_perps: vec![(inst_id.to_string(), ExchangeId::Okx, "SOL/USDT".to_string())],
            verified_perp_accounts: vec![(
                inst_id.to_string(),
                ExchangeId::Okx,
                "SOL/USDT".to_string(),
                "okx-sub1".to_string(),
            )],
            validation_store: (*node.validation_store()).clone(),
            ..Default::default()
        }),
    };
    sync_resp.runtime_config.as_mut().unwrap().account_credentials.insert(
        "okx-sub1".into(),
        LeasedAccountCredentials {
            account_id: "okx-sub1".into(),
            exchange: ExchangeId::Okx,
            is_testnet: false,
            api_key: "okx-k".into(),
            api_secret: "okx-s".into(),
            passphrase: "okx-p".into(),
            clock_offset_ms: 0,
            privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
        },
    );
    apply_control_plane_sync(&node, &sync_resp);
    node.set_new_entries_paused(false);

    let live_now_ms = Utc::now().timestamp_millis();
    node.store.update_book(make_l2_book(
        ExchangeId::Okx,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(99.95),
        dec!(100.03),
        live_now_ms - 80,
    ));

    let dispatched = evaluate_kline_live_lease_with_bars(
        &node,
        None,
        &lease_fresh_cost,
        &valid_seal,
        &bars,
        None,
        live_now_ms,
    )
    .await
    .expect("Fully compliant kline_live signal must pass all gates");
    assert!(dispatched);

    let orders = cap_exec.orders.lock().clone();
    assert_eq!(orders.len(), 1);
    let placed = &orders[0];
    assert_eq!(placed.exchange, ExchangeId::Okx);
    assert_eq!(placed.symbol, "SOL/USDT");
    // 验证数量严格按 effective_base_step = 0.2 SOL 向下取整（绝非 .round_dp(6) 小数残渣）
    assert_eq!(
        placed.quantity % dec!(0.2),
        Decimal::ZERO,
        "Order quantity {} must be an exact multiple of spec effective_base_step 0.2",
        placed.quantity
    );
    assert!(placed.quantity >= dec!(0.4));
    // 验证限价严格对齐 0.05 price_tick
    let lim_px = placed.limit_price.expect("limit price set");
    assert_eq!(
        lim_px % dec!(0.05),
        Decimal::ZERO,
        "Order limit price {} must align to spec price_tick 0.05",
        lim_px
    );
    assert_eq!(
        placed.effective_leverage,
        dec!(3),
        "OrderRequest.effective_leverage MUST reflect lease target_leverage (3x)"
    );
}

/// 对抗性回归 4：`OrderDeliveryCertainty::Ambiguous` 订单返回后，
/// 子账户在途敞口/保证金预扣与币对互斥锁必须保持跨周期冻结（绝不在退出执行函数时提前 `Drop`），直至权威查单确认终态才解锁并校准仓位！
#[tokio::test]
async fn ambiguous_order_freezes_subaccount_inflight_exposure_and_symbol_mutex_until_terminal_resolution()
{
    struct ControlledAmbiguousExecutor {
        reconcile_response: Mutex<Option<MakerOrderProgress>>,
    }

    #[async_trait]
    impl ExchangeExecutor for ControlledAmbiguousExecutor {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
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
                quote_to_usd_fx: Some(Decimal::ONE),
                success: false,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::AmbiguousTimeout,
                exchange_order_id: None,
                error: Some("504 Gateway Timeout during cross-ocean dispatch".into()),
                latency_us: 3_500_000,
                execution_microstructure: None,
            }
        }

        async fn reconcile_ambiguous_order(
            &self,
            _req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            self.reconcile_response.lock().clone()
        }
    }

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.paper = arb_config::PaperConfig::zero();
    cfg.risk.cooldown_ms_per_route = 0;
    let node = WorkerExecutionNode::from_system_config(cfg);
    let ambig_exec = Arc::new(ControlledAmbiguousExecutor {
        reconcile_response: Mutex::new(None),
    });
    node.install_custom_executor(ambig_exec.clone());

    let now_ms = Utc::now().timestamp_millis();
    node.fencer.acquire_or_renew_monotonic(1, 60_000);
    node.set_new_entries_paused(false);

    // 水合子账户 bn-sub-ambig $1,000 永续保证金、合约独占授权并绑定策略租约（2x 杠杆，$200 名义订单冻结 >= $100 初始保证金）
    node.portfolio
        .replace_account_perp_collateral("bn-sub-ambig", ExchangeId::Binance, dec!(1_000));
    node.portfolio
        .replace_account_perp_positions("bn-sub-ambig", ExchangeId::Binance, HashMap::new());
    node.portfolio
        .claim_perp_contract_exclusivity(
            "bn-sub-ambig",
            ExchangeId::Binance,
            "SOL/USDT",
            "inst-sol-ambig",
        )
        .expect("claim perp exclusivity for inst-sol-ambig");

    let mut claimed = BTreeMap::new();
    claimed.insert("binance:SOL/USDT".to_string(), "bn-sub-ambig".to_string());
    let lease = StrategyAssignmentLease {
        instance_id: "inst-sol-ambig".to_string(),
        strategy_name: "SOL Quant Trend".to_string(),
        archetype_key: "quant_vol_breakout".to_string(),
        stage_key: "production_live".to_string(),
        assigned_node_id: Some("w-01".to_string()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        symbols: vec!["SOL/USDT".to_string()],
        account_ids: vec!["bn-sub-ambig".to_string()],
        allowed_exchanges: vec![ExchangeId::Binance],
        symbol_routing_rules: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        depth_tier_key: "l2_top5".to_string(),
        min_net_spread_bps: dec!(5),
        order_notional_usd: dec!(200),
        allocated_capital_usd: dec!(1_500),
        enabled: true,
        max_loss_usd: dec!(100),
        remaining_loss_budget_usd: Some(dec!(100)),
        target_leverage: dec!(2),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: claimed,
    };
    node.set_leased_instances(vec![lease]);
    node.sync_lease_claimed_accounts(HashMap::from([(
        "inst-sol-ambig".to_string(),
        HashMap::from([("binance:SOL/USDT".to_string(), "bn-sub-ambig".to_string())]),
    )]));

    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(99.98),
        dec!(100.00),
        now_ms,
    ));

    let opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantVolBreakout,
        route_key: "quant_vol_breakout:SOL/USDT:long:binance".to_string(),
        summary: "Ambiguous SOL entry".to_string(),
        raw_spread_bps: dec!(35),
        estimated_cost_bps: dec!(10),
        factor_score_bps: dec!(25),
        edge_estimate: None,
        notional_usd: dec!(200),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".to_string(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(100.00),
            quantity: dec!(2.0),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };

    // 1. 派发并等待执行函数退出（首轮探针后仍为 AmbiguousTimeout）
    let ran = node.dispatch_opportunity_and_wait(opp.clone()).await;
    assert!(ran);

    // 2. 核心不变量断言：执行栈帧虽已退出，但子账户在途保证金预扣、实例在途名义占用与币对互斥锁必须 100% 保持冻结！
    assert_eq!(node.risk_engine.escrowed_ambiguous_count(), 1);
    assert_eq!(node.escrowed_ambiguous_plans_count(), 1);
    let frozen_margin = node
        .portfolio
        .inflight_perp_margin_frozen_for_account("bn-sub-ambig", ExchangeId::Binance, "USDT");
    assert!(
        frozen_margin >= dec!(100),
        "Subaccount in-flight perp margin MUST remain frozen while order is Ambiguous (got {})",
        frozen_margin
    );
    assert!(
        node.portfolio
            .inflight_notional_for_instance("inst-sol-ambig")
            >= dec!(190),
        "Strategy instance in-flight notional MUST remain frozen while order is Ambiguous"
    );
    assert!(
        node.exec_dispatcher
            .try_reserve_for_lane(&opp, ExecutionLane::NormalEntry)
            .is_none(),
        "Symbol/route mutex guard MUST remain locked while order is Ambiguous"
    );

    // 3. 后台首轮查单仍返回 None（网络仍不可达/未知）-> 冻结状态绝不提前松动！
    assert_eq!(node.reconcile_escrowed_ambiguous_orders_once().await, 0);
    assert_eq!(node.risk_engine.escrowed_ambiguous_count(), 1);
    assert_eq!(
        node.portfolio
            .inflight_perp_margin_frozen_for_account("bn-sub-ambig", ExchangeId::Binance, "USDT"),
        frozen_margin
    );

    // 4. 交易所恢复响应，权威查单确认该委托已在撮合引擎真实成交 2.0 SOL @ $100.00（终态）！
    *ambig_exec.reconcile_response.lock() = Some(MakerOrderProgress {
        exchange_order_id: "bn-ex-998877".to_string(),
        filled_qty: dec!(2.0),
        avg_fill_price: dec!(100.00),
        is_terminal: true,
        reported_fee: None,
        reported_fee_asset: None,
        trade_ids: Vec::new(),
        venue_updated_at_ms: None,
    });

    let resolved = node.reconcile_escrowed_ambiguous_orders_once().await;
    assert_eq!(resolved, 1);

    // 5. 终态确认后：在途冻结额度精确清零、真实持仓校准入账、币对互斥锁对称释放！
    assert_eq!(node.risk_engine.escrowed_ambiguous_count(), 0);
    assert_eq!(node.escrowed_ambiguous_plans_count(), 0);
    assert_eq!(
        node.portfolio
            .inflight_perp_margin_frozen_for_account("bn-sub-ambig", ExchangeId::Binance, "USDT"),
        Decimal::ZERO
    );
    assert_eq!(
        node.portfolio
            .inflight_notional_for_instance("inst-sol-ambig"),
        Decimal::ZERO
    );
    assert_eq!(
        node.portfolio
            .perp_position_for_account("bn-sub-ambig", ExchangeId::Binance, "SOL/USDT"),
        dec!(2.0),
        "Reconciled fill from Ambiguous state MUST accurately calibrate subaccount Perp position"
    );
    assert!(
        node.exec_dispatcher
            .try_reserve_for_lane(&opp, ExecutionLane::NormalEntry)
            .is_some(),
        "Symbol/route mutex guard MUST be released after terminal resolution"
    );
}

/// 对抗性回归 5：控制面动态配置同步（`instance_params`、`subscription_governor`、`catalog_spec_overrides`、`target_worker_shards`）、
/// Shadow/Paper 模式精度与 `min_notional` 同源拦截、以及租约 `target_leverage` 按 `(account_id, exchange, symbol)` 幂等同步。
#[tokio::test]
async fn control_sync_applies_instance_params_governor_catalog_shards_paper_spec_and_idempotent_leverage()
{
    struct SpyLeverageSetter {
        calls: Arc<AtomicUsize>,
        last_val: Arc<Mutex<String>>,
    }

    #[async_trait]
    impl VenueLeverageSetter for SpyLeverageSetter {
        async fn set_target_leverage(
            &self,
            _base_url: &str,
            cred: &SubAccountCredential,
            exchange: ExchangeId,
            symbol: &str,
            target: Decimal,
        ) -> anyhow::Result<()> {
            assert_eq!(cred.account_id, "bn-lev-sub");
            assert_eq!(exchange, ExchangeId::Binance);
            assert_eq!(symbol, "BTC/USDT");
            self.calls.fetch_add(1, Ordering::SeqCst);
            *self.last_val.lock() = target.normalize().to_string();
            Ok(())
        }
    }

    let leverage_calls = Arc::new(AtomicUsize::new(0));
    let last_leverage_val = Arc::new(Mutex::new(String::new()));
    let cfg = SystemConfig::paper_sandbox_default();
    let node = WorkerExecutionNode::from_system_config(cfg);
    node.install_custom_leverage_setter(Arc::new(SpyLeverageSetter {
        calls: Arc::clone(&leverage_calls),
        last_val: Arc::clone(&last_leverage_val),
    }));
    let now_ms = Utc::now().timestamp_millis();

    let mut inst_params = BTreeMap::new();
    inst_params.insert(
        "inst-spatial-custom".to_string(),
        json!({
            "min_net_spread_bps": "45.0",
            "order_notional_usd": "320.0"
        }),
    );

    let mut acct_creds = BTreeMap::new();
    acct_creds.insert(
        "bn-lev-sub".to_string(),
        LeasedAccountCredentials {
            account_id: "bn-lev-sub".to_string(),
            exchange: ExchangeId::Binance,
            is_testnet: false,
            api_key: "bn-lev-k".into(),
            api_secret: "bn-lev-s".into(),
            passphrase: String::new(),
            clock_offset_ms: 0,
            privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
        },
    );

    let mk_sync = |target_lev: Decimal, exec_mode: &str| WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-sg-01".to_string(),
        status: WorkerNodeStatus::Online,
        config_version: 5,
        node_lease_epoch: 2,
        lease_expires_at_ms: now_ms + 30_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![
            StrategyAssignmentLease {
                instance_id: "inst-spatial-custom".to_string(),
                strategy_name: "Custom Spatial".to_string(),
                archetype_key: "spatial_taker_taker".to_string(),
                stage_key: "shadow_paper".to_string(),
                assigned_node_id: Some("worker-sg-01".into()),
                pinned_node_id: None,
                placement_policy: PlacementPolicy::LatencyAffinity,
                primary_venue_affinity: ExchangeId::Binance,
                lease_epoch: 2,
                lease_expires_at_ms: now_ms + 30_000,
                lease_ttl_remaining_ms: 30_000,
                symbols: vec!["ETH/USDT".to_string()],
                account_ids: Vec::new(),
                allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Okx],
                symbol_routing_rules: Vec::new(),
                primary_exchange: None,
                target_exchanges: Vec::new(),
                depth_tier_key: "l2_top20".into(),
                min_net_spread_bps: dec!(5.0),
                order_notional_usd: dec!(320.0),
                allocated_capital_usd: dec!(5_000),
                enabled: true,
                max_loss_usd: Decimal::ZERO,
                remaining_loss_budget_usd: None,
                target_leverage: Decimal::ONE,
                pause_new_orders: false,
                approved_model_hash: None,
                approved_cost_model_version: None,
                kline_live_seal: None,
                claimed_accounts: BTreeMap::new(),
            },
            StrategyAssignmentLease {
                instance_id: "inst-perp-lev".to_string(),
                strategy_name: "Perp Leverage Sync".to_string(),
                archetype_key: "perp_spatial_taker".to_string(),
                stage_key: "canary_live".to_string(),
                assigned_node_id: Some("worker-sg-01".into()),
                pinned_node_id: None,
                placement_policy: PlacementPolicy::LatencyAffinity,
                primary_venue_affinity: ExchangeId::Binance,
                lease_epoch: 2,
                lease_expires_at_ms: now_ms + 30_000,
                lease_ttl_remaining_ms: 30_000,
                symbols: vec!["BTC/USDT".to_string()],
                account_ids: vec!["bn-lev-sub".to_string()],
                allowed_exchanges: vec![ExchangeId::Binance],
                symbol_routing_rules: Vec::new(),
                primary_exchange: None,
                target_exchanges: Vec::new(),
                depth_tier_key: "l2_top20".into(),
                min_net_spread_bps: dec!(5.0),
                order_notional_usd: dec!(150.0),
                allocated_capital_usd: dec!(3_000),
                enabled: true,
                max_loss_usd: Decimal::ZERO,
                remaining_loss_budget_usd: None,
                target_leverage: target_lev,
                pause_new_orders: false,
                approved_model_hash: None,
                approved_cost_model_version: None,
                kline_live_seal: None,
                claimed_accounts: BTreeMap::from([(
                    "binance:BTC/USDT".to_string(),
                    "bn-lev-sub".to_string(),
                )]),
            },
        ],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: exec_mode.to_string(),
            feed_mode: "simulated".to_string(),
            spatial_min_net_spread_bps: dec!(5.0),
            spatial_target_notional_usd: dec!(100.0),
            account_credentials: acct_creds.clone(),
            instance_params: inst_params.clone(),
            subscription_governor: Some(SubscriptionGovernorSync {
                default_depth_tier: "l2_top20".to_string(),
                default_push_speed: "realtime".to_string(),
                max_streams_per_ws_shard: 18,
                subscribe_batch_size: 8,
                subscribe_batch_interval_ms: 200,
                auto_prune_unused_topics: true,
            }),
            catalog_spec_overrides: vec![CatalogSpecOverrideSync {
                exchange: ExchangeId::Binance,
                symbol: "ETH/USDT".to_string(),
                instrument: InstrumentType::Spot,
                base_asset: "ETH".to_string(),
                quote_asset: "USDT".to_string(),
                price_tick: dec!(0.10),
                qty_step: dec!(0.50),
                min_qty: dec!(0.50),
                min_notional_usd: dec!(500.0), // 故意设高为 $500，验证 Shadow/Paper 下 $320 订单被同源 min_notional 拦截！
                contract_multiplier: Decimal::ONE,
                funding_interval_hours: 4,
            }],
            target_worker_shards: Some(6),
            ..Default::default()
        }),
    };

    // 1. 应用 Paper 模式配置同步：检查 shards、subscription_governor、catalog_spec_overrides 与 instance_params 全部生效
    apply_control_plane_sync(&node, &mk_sync(dec!(5), "paper"));
    assert_eq!(node.cluster.shard_count(), 6);
    let gov_cfg = node.subscription_governor.config();
    assert_eq!(gov_cfg.default_depth_tier, DepthTier::L2Top20);
    assert_eq!(gov_cfg.default_push_speed, PushSpeed::Realtime);
    assert_eq!(gov_cfg.max_streams_per_ws_shard, 18);

    let eth_spec = node
        .catalog
        .get(ExchangeId::Binance, "ETH/USDT", InstrumentType::Spot)
        .expect("catalog_spec_overrides must populate local InstrumentCatalog");
    assert_eq!(eth_spec.qty_step, dec!(0.50));
    assert_eq!(eth_spec.min_notional_usd, dec!(500.0));
    assert!(node
        .instance_params_snapshot()
        .contains_key("inst-spatial-custom"));

    // 2. Shadow / Paper 同源精度校验：尽管 ETH 价差高达 +80 bps（超过 instance_params 的 45 bps），
    //    但 lease.order_notional_usd = $320 < catalog_spec_overrides 的 min_notional_usd = $500 -> Paper 模式下同样必须 0 机会 / 0 成交拦截！
    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Spot,
        dec!(1999.0),
        dec!(2000.0),
        now_ms,
    ));
    node.store.update_book(make_l2_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        dec!(2022.0),
        dec!(2023.0),
        now_ms,
    ));
    node.evaluate_dirty_batch(&["ETH/USDT".to_string()]).await;
    assert_eq!(
        node.fills_total(),
        0,
        "Shadow/Paper mode MUST enforce catalog min_notional_usd ($500 > $320) identically to Live mode"
    );

    // 3. 切入 Live 模式验证按 (account_id, exchange, symbol) 幂等同步 target_leverage：
    //    首次 target_leverage = 5x -> 发送 1 次请求；再次同步相同 5x -> 命中缓存发送 0 次请求；变更为 3x -> 仅再发送 1 次请求！
    apply_control_plane_sync(&node, &mk_sync(dec!(5), "live"));
    let _ = node.sync_leased_target_leverages_once().await;
    assert_eq!(leverage_calls.load(Ordering::SeqCst), 1);
    assert_eq!(last_leverage_val.lock().as_str(), "5");
    assert_eq!(
        node.cached_synced_leverage("bn-lev-sub", ExchangeId::Binance, "BTC/USDT"),
        Some(dec!(5))
    );

    // 重复调用：100% 命中幂等缓存，0 额外 REST 写请求！
    assert_eq!(node.sync_leased_target_leverages_once().await, 0);
    assert_eq!(leverage_calls.load(Ordering::SeqCst), 1);

    // 变更租约 target_leverage 为 3x -> 按需精确同步 1 次！
    apply_control_plane_sync(&node, &mk_sync(dec!(3), "live"));
    let _ = node.sync_leased_target_leverages_once().await;
    assert_eq!(leverage_calls.load(Ordering::SeqCst), 2);
    assert_eq!(last_leverage_val.lock().as_str(), "3");
    assert_eq!(
        node.cached_synced_leverage("bn-lev-sub", ExchangeId::Binance, "BTC/USDT"),
        Some(dec!(3))
    );
}

/// 对抗性回归 6：缩放后二次 L2 重算对 `PositionLifecycle::Pair` 按单腿名义权重 $w_i = N_i / \sum_j N_j$ 加权汇总（消除 `2x` 双倍累加与 $\beta$ 权重丢失），
/// 且单腿 `PositionLifecycle::Directional` Taker 往返点差损耗为 `1.0 * sp`（被动 Maker 入场 + Taker 平仓为 `0.5 * sp`）。
#[test]
fn pair_post_scale_recalc_weights_by_notional_and_directional_taker_charges_full_spread() {
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.exchanges.binance.perp_taker_fee_bps = dec!(4.0);
    cfg.exchanges.binance.perp_maker_fee_bps = Some(dec!(1.0));
    cfg.exchanges.okx.perp_taker_fee_bps = dec!(10.0);
    let node = WorkerExecutionNode::from_system_config(cfg);
    let now_ms = Utc::now().timestamp_millis();

    // Binance BTC/USDT Perp: mid = 100.00, spread = 0.06 -> 6 bps
    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        dec!(99.97),
        dec!(100.03),
        now_ms,
    ));
    // OKX ETH/USDT Perp: mid = 100.00, spread = 0.12 -> 12 bps
    node.store.update_book(make_l2_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Perp,
        dec!(99.94),
        dec!(100.06),
        now_ms,
    ));

    let mk_test_lease = |archetype: &str| StrategyAssignmentLease {
        instance_id: format!("inst-{archetype}"),
        strategy_name: archetype.to_string(),
        archetype_key: archetype.to_string(),
        stage_key: "canary_live".to_string(),
        assigned_node_id: Some("w-01".into()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        symbols: vec!["BTC/USDT".into(), "ETH/USDT".into()],
        account_ids: Vec::new(),
        allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Okx],
        symbol_routing_rules: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        depth_tier_key: "l2_top5".into(),
        min_net_spread_bps: dec!(1.0),
        order_notional_usd: dec!(150.0),
        allocated_capital_usd: dec!(3_000),
        enabled: true,
        max_loss_usd: Decimal::ZERO,
        remaining_loss_budget_usd: None,
        target_leverage: dec!(3),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: BTreeMap::new(),
    };

    // 1. Pair 策略（非对称 beta 配重：Leg0 Binance BTC $100 vs Leg1 OKX ETH $50 -> w0 = 2/3, w1 = 1/3）：
    // 加权单边费率应为 (2/3)*4 + (1/3)*10 = 6.0 bps（旧无权重累加误算为 4 + 10 = 14.0 bps！）
    // 加权往返点差应为 (2/3)*6 + (1/3)*12 = 8.0 bps
    let mut pair_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        algorithm: AlgorithmId::QuantPairMeanReversion,
        route_key: "quant_pair_mr:BTC/USDT:ETH/USDT".into(),
        summary: "beta weighted pair".into(),
        raw_spread_bps: dec!(70.0),
        estimated_cost_bps: dec!(20.0),
        factor_score_bps: dec!(50.0),
        edge_estimate: None,
        notional_usd: dec!(150.0),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(100.00),
                quantity: dec!(1.0),
                client_order_id: None,
                reduce_only: false,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Okx,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(100.00),
                quantity: dec!(0.5),
                client_order_id: None,
                reduce_only: false,
            },
        ],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    let pair_lease = mk_test_lease("quant_pair_mean_reversion");
    assert!(node.verify_scaled_l2_vwap_depth(&mut pair_opp, &pair_lease));
    let pair_cost = pair_opp.cost_breakdown.expect("pair cost breakdown");
    assert!(
        (pair_cost.entry_fee_bps - dec!(6.0)).abs() <= dec!(0.05),
        "Pair entry_fee_bps must be beta-weighted ~6.0 bps (not unweighted 14.0 bps), got {}",
        pair_cost.entry_fee_bps
    );
    assert!(
        (pair_cost.exit_fee_bps - dec!(6.0)).abs() <= dec!(0.05),
        "Pair exit_fee_bps must be beta-weighted ~6.0 bps, got {}",
        pair_cost.exit_fee_bps
    );
    assert!(
        (pair_cost.spread_crossing_bps - dec!(8.0)).abs() <= dec!(0.05),
        "Pair round-trip spread_crossing_bps must be beta-weighted full spread ~8.0 bps, got {}",
        pair_cost.spread_crossing_bps
    );

    // 2. 单腿 Directional Taker 往返（QuantVolBreakout on OKX ETH/USDT, spread = 12 bps）-> 往返点差损耗 = 1.0 * 12 = 12.0 bps
    let mut dir_taker_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantVolBreakout,
        route_key: "quant_vol_breakout:ETH/USDT:long:okx".into(),
        summary: "directional taker".into(),
        raw_spread_bps: dec!(50.0),
        estimated_cost_bps: dec!(32.0),
        factor_score_bps: dec!(18.0),
        edge_estimate: None,
        notional_usd: dec!(100.0),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Okx,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(100.06),
            quantity: dec!(1.0),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    let dir_taker_lease = mk_test_lease("quant_vol_breakout");
    assert!(node.verify_scaled_l2_vwap_depth(&mut dir_taker_opp, &dir_taker_lease));
    let taker_cost = dir_taker_opp.cost_breakdown.unwrap();
    assert_eq!(
        taker_cost.spread_crossing_bps,
        dec!(12.0),
        "Directional Taker round-trip MUST charge 1.0 * spread (12.0 bps)"
    );

    // 3. 单腿 Directional 被动 Maker 入场 + Taker 平仓（QuantBollingerLimitFade on OKX ETH/USDT, spread = 12 bps）-> 0.5 * 12 = 6.0 bps
    let mut dir_maker_opp = dir_taker_opp.clone();
    dir_maker_opp.algorithm = AlgorithmId::QuantBollingerLimitFade;
    dir_maker_opp.route_key = "quant_bb_fade:ETH/USDT:long:okx".into();
    dir_maker_opp.legs[0].expected_price = dec!(99.94);
    let dir_maker_lease = mk_test_lease("quant_bollinger_limit_fade");
    assert!(node.verify_scaled_l2_vwap_depth(&mut dir_maker_opp, &dir_maker_lease));
    let maker_cost = dir_maker_opp.cost_breakdown.unwrap();
    assert_eq!(
        maker_cost.spread_crossing_bps,
        dec!(6.0),
        "Directional Passive Maker entry + Taker exit MUST charge 0.5 * spread (6.0 bps)"
    );
}

/// 对抗性回归 7：真实 `LiveRestExecutor` 路径下 `Ambiguous` 委托经 REST 对账 + 私有 WS 回报终态时，`AccountPortfolio` 严格只结算 `1` 次（绝不 `2x/3x` 翻倍！），
/// 使用真实 `client_order_id`（零 `"ambig-..."` 伪造），且托管超 `90s` 仍未决时自动触发局部 `Reduce-Only` 冻结并释放全部托管守卫！
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_rest_executor_ambiguous_fill_settles_portfolio_once_and_90s_timeout_freezes_reduce_only()
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum MockQueryBehavior {
        ReturnFilled2Sol,
        Return503Unreachable,
    }

    let query_mode = Arc::new(Mutex::new(MockQueryBehavior::ReturnFilled2Sol));
    let observed_coids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let q_mode_srv = Arc::clone(&query_mode);
    let coids_srv = Arc::clone(&observed_coids);
    let srv_handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let qm = Arc::clone(&q_mode_srv);
            let cs = Arc::clone(&coids_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req_txt = String::from_utf8_lossy(&buf[..n]);
                let first_line = req_txt.lines().next().unwrap_or("");
                // 提取 URL 或 body 中的 newClientOrderId / origClientOrderId
                for part in req_txt.split(|c: char| c == '&' || c == '?' || c.is_whitespace()) {
                    if let Some(v) = part
                        .strip_prefix("newClientOrderId=")
                        .or_else(|| part.strip_prefix("origClientOrderId="))
                    {
                        cs.lock().push(v.trim().to_string());
                    }
                }
                let (status_line, body) = if first_line.starts_with("POST /fapi/v1/order") {
                    (
                        "HTTP/1.1 503 Service Unavailable",
                        r#"{"code":-1001,"msg":"Internal error; unable to process your request"}"#
                            .to_string(),
                    )
                } else if first_line.starts_with("GET /fapi/v1/order") {
                    let mode = *qm.lock();
                    match mode {
                        MockQueryBehavior::ReturnFilled2Sol => {
                            let coid = cs
                                .lock()
                                .last()
                                .cloned()
                                .unwrap_or_else(|| "coid".to_string());
                            (
                                "HTTP/1.1 200 OK",
                                format!(
                                    r#"{{"orderId":8899001,"symbol":"SOLUSDT","status":"FILLED","clientOrderId":"{coid}","price":"100.00","avgPrice":"100.00","origQty":"2.0","executedQty":"2.0","cumQuote":"200.00","type":"LIMIT","side":"BUY","time":1780000000000,"updateTime":1780000000100}}"#
                                ),
                            )
                        }
                        MockQueryBehavior::Return503Unreachable => (
                            "HTTP/1.1 503 Service Unavailable",
                            r#"{"code":-1001,"msg":"Upstream timeout"}"#.to_string(),
                        ),
                    }
                } else {
                    ("HTTP/1.1 200 OK", "[]".to_string())
                };
                let resp = format!(
                    "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = ExecutionMode::Live;
    cfg.risk.cooldown_ms_per_route = 0;
    cfg.exchanges.binance.perp_rest_url = format!("http://{addr}");
    cfg.exchanges.binance.spot_rest_url = format!("http://{addr}");
    let node = WorkerExecutionNode::from_system_config(cfg);

    struct NoopLevSetter;
    #[async_trait]
    impl VenueLeverageSetter for NoopLevSetter {
        async fn set_target_leverage(
            &self,
            _base_url: &str,
            _cred: &SubAccountCredential,
            _exchange: ExchangeId,
            _symbol: &str,
            _target: Decimal,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }
    node.install_custom_leverage_setter(Arc::new(NoopLevSetter));

    let now_ms = Utc::now().timestamp_millis();
    node.fencer.acquire_or_renew_monotonic(1, 60_000);
    node.set_new_entries_paused(false);

    node.credential_vault.sync_sub_accounts(HashMap::from([
        (
            "bn-live-sub".to_string(),
            SubAccountCredential {
                account_id: "bn-live-sub".to_string(),
                exchange: ExchangeId::Binance,
                is_testnet: true,
                api_key: "bn-live-test-key".to_string(),
                api_secret: "bn-live-test-secret".to_string(),
                passphrase: String::new(),
                clock_offset_ms: 0,
            },
        ),
        (
            "bn-live-sub-eth".to_string(),
            SubAccountCredential {
                account_id: "bn-live-sub-eth".to_string(),
                exchange: ExchangeId::Binance,
                is_testnet: true,
                api_key: "bn-live-eth-key".to_string(),
                api_secret: "bn-live-eth-secret".to_string(),
                passphrase: String::new(),
                clock_offset_ms: 0,
            },
        ),
    ]));
    node.portfolio
        .replace_account_perp_collateral("bn-live-sub", ExchangeId::Binance, dec!(2_000));
    node.portfolio
        .replace_account_perp_positions("bn-live-sub", ExchangeId::Binance, HashMap::new());
    node.portfolio
        .replace_account_perp_collateral("bn-live-sub-eth", ExchangeId::Binance, dec!(2_000));
    node.portfolio
        .replace_account_perp_positions("bn-live-sub-eth", ExchangeId::Binance, HashMap::new());

    node.catalog.upsert_spec(InstrumentSpec {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        instrument: InstrumentType::Perp,
        base_asset: "SOL".to_string(),
        quote_asset: "USDT".to_string(),
        price_tick: dec!(0.01),
        qty_step: dec!(0.1),
        min_qty: dec!(0.1),
        min_notional_usd: dec!(5),
        contract_multiplier: Decimal::ONE,
        funding_interval_hours: 8,
        deposit_enabled: true,
        withdraw_enabled: true,
        quote_deposit_enabled: true,
        quote_withdraw_enabled: true,
    });
    node.catalog.upsert_spec(InstrumentSpec {
        exchange: ExchangeId::Binance,
        symbol: "ETH/USDT".to_string(),
        instrument: InstrumentType::Perp,
        base_asset: "ETH".to_string(),
        quote_asset: "USDT".to_string(),
        price_tick: dec!(0.01),
        qty_step: dec!(0.01),
        min_qty: dec!(0.01),
        min_notional_usd: dec!(5),
        contract_multiplier: Decimal::ONE,
        funding_interval_hours: 8,
        deposit_enabled: true,
        withdraw_enabled: true,
        quote_deposit_enabled: true,
        quote_withdraw_enabled: true,
    });

    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(99.98),
        dec!(100.00),
        now_ms,
    ));
    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Perp,
        dec!(1999.80),
        dec!(2000.00),
        now_ms,
    ));

    // 使用经过 T0 验证的 EdgeEstimate（绕开模型查表，直测 LiveRestExecutor + ambiguous_escrow SSOT 结算）
    let mut vs = ValidationStore::new();
    let mut obs = Vec::new();
    for sym in ["SOL/USDT", "ETH/USDT"] {
        for side in [Side::Buy, Side::Sell] {
            for i in 0..25i64 {
                obs.push(CostObservation {
                    key: CostBucketKey::new(
                        ExchangeId::Binance,
                        sym,
                        InstrumentType::Perp,
                        side,
                        OrderType::IocLimit,
                        NotionalBucket::Small100,
                    ),
                    timestamp_ms: now_ms - 5_000 + i,
                    explicit_fee_bps: dec!(4.0),
                    half_spread_bps: dec!(1.0),
                    vwap_impact_bps: dec!(0.5),
                    realization_slippage_bps: dec!(0.5),
                    fx_drag_bps: Decimal::ZERO,
                });
            }
        }
    }
    let mut tbl = EmpiricalCostTable::from_observations("live_ambig_cost_v1", now_ms + 60_000, 20, &obs);
    tbl.provenance = Some(CostTableProvenance {
        origin: CostTableOrigin::LiveExecutionHarvest,
        harvest_run_id: Uuid::new_v4(),
        source_execution_count: obs.len() as u64,
        source_execution_ids_sha256: format!("sha256:{}", "1".repeat(64)),
        harvested_at_ms: now_ms - 1_000,
        conservative_multiplier: Decimal::ONE,
        source_dataset_fidelity: Some(DataFidelity::RawL2),
        dataset_capture_chain_hmac: Some(format!("hmac-sha256:{}", "2".repeat(64))),
        server_seal_hmac: format!("hmac-sha256:{}", "3".repeat(64)),
    });
    vs.register_cost_table(tbl).unwrap();
    node.sync_validation_store(vs);

    // 绑定带合法 K 线封条的实盘租约，走完整实盘 LiveRestExecutor 通道
    let secret = "live-ambig-ssot-cluster-secret-32b";
    node.set_cluster_secret(secret);
    let mk_kline_seal_for = |inst: &str, sym: &str| {
        let cand = KlineStrategyCandidate {
            strategy_id: format!("cand-{sym}"),
            title_zh: sym.to_string(),
            family: LabStrategyFamily::FundingCarryTrend,
            symbols: vec![sym.to_string()],
            timeframe: KlineTimeframe::H1,
            params: StrategyParamSpec::FundingCarryTrend {
                ma_bars: 8,
                trend_ema: 10,
                max_abs_hourly_rate: dec!(0.005),
                sl_atr: dec!(2.0),
            },
        };
        let mut s = KlineLiveAdmissionSeal {
            source_strategy_id: cand.strategy_id.clone(),
            family_key: cand.family.as_key().to_string(),
            timeframe: "1h".to_string(),
            venue: ExchangeId::Binance,
            symbol: sym.to_string(),
            candidate_json: serde_json::to_string(&cand).unwrap(),
            kline_code_sha256: kline_screening_code_fingerprint(),
            kline_params_sha256: cand.compute_params_sha256(),
            screening_run_id: "run-ambig-ssot".into(),
            gates_passed: 6,
            passed_all_six: true,
            oos_net_return_pct: dec!(24.0),
            oos_max_drawdown_pct: dec!(3.0),
            oos_sharpe: dec!(2.5),
            oos_trades: 30,
            max_notional_usd: dec!(250),
            anchor_bar_close_ms: now_ms - 3_600_000,
            sealed_at_ms: now_ms - 10_000,
            valid_until_ms: now_ms + 3_600_000,
            server_seal_hmac: String::new(),
        };
        s.sign_hmac_sha256(inst, secret);
        s
    };

    let lease_sol = StrategyAssignmentLease {
        instance_id: "inst-live-sol".to_string(),
        strategy_name: "Live SOL".to_string(),
        archetype_key: "quant_mtf_trend_trailing".to_string(),
        stage_key: "canary_live".to_string(),
        assigned_node_id: Some("w-01".into()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        symbols: vec!["SOL/USDT".to_string()],
        account_ids: vec!["bn-live-sub".to_string()],
        allowed_exchanges: vec![ExchangeId::Binance],
        symbol_routing_rules: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        depth_tier_key: "l2_top5".into(),
        min_net_spread_bps: dec!(5.0),
        order_notional_usd: dec!(200.0),
        allocated_capital_usd: dec!(2_000.0),
        enabled: true,
        max_loss_usd: dec!(100),
        remaining_loss_budget_usd: Some(dec!(100)),
        target_leverage: dec!(4),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: Some("live_ambig_cost_v1".into()),
        kline_live_seal: Some(mk_kline_seal_for("inst-live-sol", "SOL/USDT")),
        claimed_accounts: BTreeMap::from([(
            "binance:SOL/USDT".to_string(),
            "bn-live-sub".to_string(),
        )]),
    };
    let mut lease_eth = lease_sol.clone();
    lease_eth.instance_id = "inst-live-eth".to_string();
    lease_eth.symbols = vec!["ETH/USDT".to_string()];
    lease_eth.account_ids = vec!["bn-live-sub-eth".to_string()];
    lease_eth.kline_live_seal = Some(mk_kline_seal_for("inst-live-eth", "ETH/USDT"));
    lease_eth.claimed_accounts =
        BTreeMap::from([("binance:ETH/USDT".to_string(), "bn-live-sub-eth".to_string())]);

    let sync_init = WorkerCommandSyncResponse {
        ok: true,
        node_id: "w-01".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![lease_sol.clone(), lease_eth.clone()],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "live".into(),
            feed_mode: "simulated".into(),
            hydrated_accounts: vec![
                HydratedAccountBalance {
                    account_id: "bn-live-sub".into(),
                    exchange: ExchangeId::Binance,
                    spot_balances: BTreeMap::new(),
                    perp_collateral_usd: dec!(2_000),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_positions: BTreeMap::new(),
                    perp_entry_prices: BTreeMap::new(),
                    perp_used_margins_usd: BTreeMap::new(),
                    synced_order_filled_qty: BTreeMap::new(),
                    synced_at_ms: now_ms,
                },
                HydratedAccountBalance {
                    account_id: "bn-live-sub-eth".into(),
                    exchange: ExchangeId::Binance,
                    spot_balances: BTreeMap::new(),
                    perp_collateral_usd: dec!(2_000),
                    perp_wallet_balance_usd: None,
                    perp_equity_usd: None,
                    perp_positions: BTreeMap::new(),
                    perp_entry_prices: BTreeMap::new(),
                    perp_used_margins_usd: BTreeMap::new(),
                    synced_order_filled_qty: BTreeMap::new(),
                    synced_at_ms: now_ms,
                },
            ],
            account_credentials: BTreeMap::from([
                (
                    "bn-live-sub".into(),
                    LeasedAccountCredentials {
                        account_id: "bn-live-sub".into(),
                        exchange: ExchangeId::Binance,
                        is_testnet: true,
                        api_key: "bn-live-test-key".into(),
                        api_secret: "bn-live-test-secret".into(),
                        passphrase: String::new(),
                        clock_offset_ms: 0,
                        privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
                    },
                ),
                (
                    "bn-live-sub-eth".into(),
                    LeasedAccountCredentials {
                        account_id: "bn-live-sub-eth".into(),
                        exchange: ExchangeId::Binance,
                        is_testnet: true,
                        api_key: "bn-live-eth-key".into(),
                        api_secret: "bn-live-eth-secret".into(),
                        passphrase: String::new(),
                        clock_offset_ms: 0,
                        privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
                    },
                ),
            ]),
            verified_perps: vec![
                ("inst-live-sol".into(), ExchangeId::Binance, "SOL/USDT".into()),
                ("inst-live-eth".into(), ExchangeId::Binance, "ETH/USDT".into()),
            ],
            verified_perp_accounts: vec![
                (
                    "inst-live-sol".into(),
                    ExchangeId::Binance,
                    "SOL/USDT".into(),
                    "bn-live-sub".into(),
                ),
                (
                    "inst-live-eth".into(),
                    ExchangeId::Binance,
                    "ETH/USDT".into(),
                    "bn-live-sub-eth".into(),
                ),
            ],
            validation_store: (*node.validation_store()).clone(),
            ..Default::default()
        }),
    };
    apply_control_plane_sync(&node, &sync_init);
    node.set_new_entries_paused(false);

    // === Part A: POST 503 -> Ambiguous 托管 -> REST + WS 双通道到达 -> AccountPortfolio 精确只记 1 次 (2.0 SOL)！ ===
    *query_mode.lock() = MockQueryBehavior::Return503Unreachable;
    let sol_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantMtfTrendTrailing,
        route_key: "kline_oms:inst-live-sol:binance:1h:SOL/USDT".into(),
        summary: "Live SOL ambiguous".into(),
        raw_spread_bps: dec!(85),
        estimated_cost_bps: dec!(12),
        factor_score_bps: dec!(73),
        edge_estimate: None,
        notional_usd: dec!(200),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(100.00),
            quantity: dec!(2.0),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: Utc::now().timestamp_millis(),
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    assert!(node.dispatch_opportunity_and_wait(sol_opp).await);
    assert_eq!(node.escrowed_ambiguous_plans_count(), 1);
    assert!(
        node.active_exposure_instance_ids()
            .contains(&"inst-live-sol".to_string()),
        "Heartbeat active_exposure_instance_ids MUST include escrowed ambiguous instance"
    );

    let sent_coid = observed_coids
        .lock()
        .first()
        .cloned()
        .expect("observed real client_order_id");
    assert!(
        !sent_coid.starts_with("ambig-"),
        "Must use real client_order_id, never fabricated ambig-* fallback: {sent_coid}"
    );

    // 交易所恢复返回 FILLED 2.0 SOL：执行 REST 权威对账，并再注入重复的 WS 终态回报，验证仓位绝不翻倍！
    *query_mode.lock() = MockQueryBehavior::ReturnFilled2Sol;
    let resolved_a = node.reconcile_escrowed_ambiguous_orders_once().await;
    assert_eq!(resolved_a, 1);
    let _ = node.handle_terminal_ws_order_for_ambiguous_escrow(
        &sent_coid,
        dec!(2.0),
        dec!(100.00),
        dec!(0.08),
        Utc::now().timestamp_millis(),
    );

    assert_eq!(
        node.portfolio
            .perp_position_for_account("bn-live-sub", ExchangeId::Binance, "SOL/USDT"),
        dec!(2.0),
        "LiveRestExecutor + ambiguous_escrow SSOT MUST settle AccountPortfolio EXACTLY ONCE (2.0 SOL, never 4.0 or 6.0)"
    );
    assert_eq!(node.escrowed_ambiguous_plans_count(), 0);

    // === Part B: 持续 503 超过 MAX_AMBIGUOUS_ESCROW_WAIT_MS (90s) -> 自动熔断 Reduce-Only 冻结并释放全部托管锁！ ===
    *query_mode.lock() = MockQueryBehavior::Return503Unreachable;
    node.risk_engine.reset_circuit_breaker();
    node.risk_engine.clear_cooldown();
    let eth_sent_ms = Utc::now().timestamp_millis();
    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Perp,
        dec!(1999.80),
        dec!(2000.00),
        eth_sent_ms,
    ));
    let eth_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantMtfTrendTrailing,
        route_key: "kline_oms:inst-live-eth:binance:1h:ETH/USDT".into(),
        summary: "Live ETH 90s timeout".into(),
        raw_spread_bps: dec!(85),
        estimated_cost_bps: dec!(12),
        factor_score_bps: dec!(73),
        edge_estimate: None,
        notional_usd: dec!(200),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(2000.00),
            quantity: dec!(0.10),
            client_order_id: None,
            reduce_only: false,
        }],
        detected_at_ms: eth_sent_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    assert!(
        node.dispatch_opportunity_and_wait(eth_opp.clone()).await,
        "ETH dispatch failed: gate_notices={:?} admission_rejs={:?}",
        node.snapshot_instance_gate_notices(),
        node.admission_rejection_snapshot()
    );
    assert_eq!(node.escrowed_ambiguous_plans_count(), 1);
    assert_eq!(node.risk_engine.escrowed_ambiguous_count(), 1);
    assert!(!node.risk_engine.is_scope_frozen_reduce_only(
        Some("bn-live-sub-eth"),
        ExchangeId::Binance,
        "ETH/USDT"
    ));

    // 30s 时未达 90s 上限：保持冻结，不提前释放
    assert_eq!(
        node.reconcile_escrowed_ambiguous_orders_at(eth_sent_ms + 30_000)
            .await,
        0
    );
    assert_eq!(node.escrowed_ambiguous_plans_count(), 1);

    // 超过 90s 上限：触发第 ③ 出口熔断！
    let force_released = node
        .reconcile_escrowed_ambiguous_orders_at(
            eth_sent_ms + MAX_AMBIGUOUS_ESCROW_WAIT_MS + 1_000,
        )
        .await;
    assert_eq!(force_released, 1);
    assert_eq!(node.escrowed_ambiguous_plans_count(), 0);
    assert_eq!(node.risk_engine.escrowed_ambiguous_count(), 0);
    assert_eq!(
        node.portfolio
            .inflight_perp_margin_frozen_for_account("bn-live-sub-eth", ExchangeId::Binance, "USDT"),
        Decimal::ZERO,
        "90s timeout breaker MUST release in-flight margin guard to prevent permanent capital leak"
    );
    assert!(
        node.exec_dispatcher
            .try_reserve_for_lane(&eth_opp, ExecutionLane::NormalEntry)
            .is_some(),
        "90s timeout breaker MUST release dispatcher symbol/lane mutex"
    );
    assert!(
        node.risk_engine.is_scope_frozen_reduce_only(
            Some("bn-live-sub-eth"),
            ExchangeId::Binance,
            "ETH/USDT"
        ),
        "90s timeout breaker MUST freeze (bn-live-sub-eth, Binance, ETH/USDT) as Reduce-Only"
    );

    srv_handle.abort();
}

/// 对抗性回归 8：
/// 1) 无租约休眠后恢复 `allowed_exchanges: []` 未限定租约时，重新点亮全部非隔离交易所行情开关（AstralX 按 key 门控）；
/// 2) `RevokeStrategyLease` 先保留存量凭据完成撤单，再将默认池与空字典 `{}` 子账户内存私钥 100% 擦空；
/// 3) 围栏期空 `leased_instances` 下 `ReduceOnlyExit` 回退 `fenced_position_account_routing` 进入 `escape_exec_tx` 执行，绝不误丢弃；
/// 4) `sync_account_fee_overrides` 同步转发至 `LiveRestExecutor`。
#[tokio::test]
async fn fenced_reduce_only_exit_unscoped_ws_wakeup_revoke_cancel_before_cred_wipe_and_vip_fee_forwarding()
{
    struct RevokeAndEscapeSpyExec {
        vault: CredentialVault,
        cancel_saw_valid_sub_key: AtomicBool,
        escape_exit_observed_keys_and_lev: Mutex<Vec<(Option<String>, Decimal)>>,
    }

    #[async_trait]
    impl ExchangeExecutor for RevokeAndEscapeSpyExec {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            let k = self
                .vault
                .active_credential_for(req.exchange)
                .map(|c| c.api_key);
            if req.reduce_only {
                self.escape_exit_observed_keys_and_lev
                    .lock()
                    .push((k, req.effective_leverage));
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
                filled_qty: req.quantity,
                avg_fill_price: req.limit_price.unwrap_or(dec!(100)),
                fee_usd: dec!(0.01),
                authoritative_fee_usd: None,
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: req.is_rollback,
                certainty: OrderDeliveryCertainty::Confirmed,
                exchange_order_id: Some("esc-ok".into()),
                error: None,
                latency_us: 100,
                execution_microstructure: None,
            }
        }

        async fn cancel_maker_order(
            &self,
            req: &OrderRequest,
            exchange_order_id: &str,
        ) -> Option<MakerOrderProgress> {
            if let Some(cred) = self.vault.active_credential_for(req.exchange) {
                if cred.api_key == "bn-revoke-sub-api-key" {
                    self.cancel_saw_valid_sub_key.store(true, Ordering::SeqCst);
                }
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
    }

    let now_ms = Utc::now().timestamp_millis();
    let cfg = SystemConfig::paper_sandbox_default();
    let node = WorkerExecutionNode::from_system_config(cfg);
    let spy = Arc::new(RevokeAndEscapeSpyExec {
        vault: node.credential_vault.clone(),
        cancel_saw_valid_sub_key: AtomicBool::new(false),
        escape_exit_observed_keys_and_lev: Mutex::new(Vec::new()),
    });
    node.install_custom_executor(spy.clone());

    // === 1. Live 行情无租约休眠 -> 全部 6 所 WS 关闭；随后下发 allowed_exchanges: [] 租约（Hotcoin 隔离，无 AstralX key）-> 4 所自动恢复点亮！ ===
    let empty_live_sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "w-wakeup".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: now_ms + 30_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: Vec::new(),
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "live".into(),
            feed_mode: "live".into(),
            isolated_venues: vec![ExchangeId::Hotcoin],
            ..Default::default()
        }),
    };
    apply_control_plane_sync(&node, &empty_live_sync);
    {
        let exs = node.config_mgr.get().exchanges;
        assert!(!exs.binance.enabled && !exs.okx.enabled && !exs.bybit.enabled);
        assert!(!exs.hotcoin.enabled && !exs.hyperliquid.enabled && !exs.astralx.enabled);
    }

    let unscoped_lease = StrategyAssignmentLease {
        instance_id: "inst-unscoped-spatial".into(),
        strategy_name: "Unscoped Spatial".into(),
        archetype_key: "spatial_taker_taker".into(),
        stage_key: "shadow_paper".into(),
        assigned_node_id: Some("w-wakeup".into()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 2,
        lease_expires_at_ms: now_ms + 30_000,
        lease_ttl_remaining_ms: 30_000,
        symbols: vec!["SOL/USDT".into()],
        account_ids: Vec::new(),
        allowed_exchanges: Vec::new(), // allowed_exchanges: [] 未限定租约
        symbol_routing_rules: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        depth_tier_key: "l2_top5".into(),
        min_net_spread_bps: dec!(5),
        order_notional_usd: dec!(100),
        allocated_capital_usd: dec!(2_000),
        enabled: true,
        max_loss_usd: Decimal::ZERO,
        remaining_loss_budget_usd: None,
        target_leverage: Decimal::ONE,
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: BTreeMap::new(),
    };
    let mut wakeup_sync = empty_live_sync.clone();
    wakeup_sync.node_lease_epoch = 2;
    wakeup_sync.assigned_leases = vec![unscoped_lease];
    apply_control_plane_sync(&node, &wakeup_sync);
    {
        let exs = node.config_mgr.get().exchanges;
        assert!(
            exs.binance.enabled && exs.okx.enabled && exs.bybit.enabled && exs.hyperliquid.enabled,
            "Non-isolated venues MUST wake up when allowed_exchanges: [] lease arrives after sleep"
        );
        assert!(!exs.hotcoin.enabled, "Isolated Hotcoin MUST stay disabled");
        assert!(
            !exs.astralx.enabled,
            "Keyless AstralX in live feed mode MUST stay disabled"
        );
    }

    // === 2. 先撤单后擦除凭据：RevokeStrategyLease 撤单瞬间子账户密钥仍在内存，命令结束后空字典 {} 彻底擦空内存私钥！ ===
    let agent_cfg = WorkerAgentConfig {
        node_id: "w-wakeup".into(),
        hostname: "host".into(),
        region: "ap-southeast-1".into(),
        zone: "sg-1".into(),
        listen_addr: "127.0.0.1:19099".into(),
        control_url: "http://127.0.0.1:18080".into(),
        cluster_secret: "revoke-test-cluster-secret-32bytes".into(),
        worker_shards: 2,
        tags: Vec::new(),
    };
    let mut active_lease = StrategyAssignmentLease {
        instance_id: "inst-revoke-target".into(),
        strategy_name: "Maker To Revoke".into(),
        archetype_key: "quant_bollinger_limit_fade".into(),
        stage_key: "canary_live".into(),
        assigned_node_id: Some("w-wakeup".into()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 3,
        lease_expires_at_ms: now_ms + 30_000,
        lease_ttl_remaining_ms: 30_000,
        symbols: vec!["SOL/USDT".into()],
        account_ids: vec!["bn-revoke-sub".into()],
        allowed_exchanges: vec![ExchangeId::Binance],
        symbol_routing_rules: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        depth_tier_key: "l2_top5".into(),
        min_net_spread_bps: dec!(5),
        order_notional_usd: dec!(100),
        allocated_capital_usd: dec!(1_000),
        enabled: true,
        max_loss_usd: dec!(50),
        remaining_loss_budget_usd: Some(dec!(50)),
        target_leverage: dec!(5),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: BTreeMap::from([(
            "binance:SOL/USDT".into(),
            "bn-revoke-sub".into(),
        )]),
    };
    let grant_sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "w-wakeup".into(),
        status: WorkerNodeStatus::Online,
        config_version: 2,
        node_lease_epoch: 3,
        lease_expires_at_ms: now_ms + 30_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![active_lease.clone()],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "paper".into(),
            feed_mode: "simulated".into(),
            binance_key: Some("bn-pool-default-key".into()),
            binance_secret: Some("bn-pool-default-sec".into()),
            account_credentials: BTreeMap::from([(
                "bn-revoke-sub".into(),
                LeasedAccountCredentials {
                    account_id: "bn-revoke-sub".into(),
                    exchange: ExchangeId::Binance,
                    is_testnet: false,
                    api_key: "bn-revoke-sub-api-key".into(),
                    api_secret: "bn-revoke-sub-api-sec".into(),
                    passphrase: String::new(),
                    clock_offset_ms: 0,
                    privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
                },
            )]),
            ..Default::default()
        }),
    };
    let (g_sync, g_meta) =
        parse_sync_response_metadata(serde_json::to_value(&grant_sync).unwrap()).unwrap();
    assert!(apply_authenticated_full_sync(&agent_cfg, &node, g_sync, g_meta).await);
    assert!(node
        .credential_vault
        .credential_for_account("bn-revoke-sub")
        .is_some());

    // 登记一笔归属 inst-revoke-target / bn-revoke-sub 的在途 Open 挂单
    node.coordinator
        .order_fsm()
        .register_pending_order_for_instance(
            "bn-revoke-sub",
            Some("inst-revoke-target"),
            &OrderRequest {
                client_order_id: "maker-to-cancel-on-revoke".into(),
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                order_type: OrderType::PostOnly,
                quantity: dec!(1.0),
                limit_price: Some(dec!(99.90)),
                decision_expected_price: Some(dec!(99.90)),
                is_rollback: false,
                reduce_only: false,
                effective_leverage: dec!(5),
            },
            now_ms,
        );
    let _ = node.coordinator.order_fsm().apply_update_input(
        "maker-to-cancel-on-revoke",
        arb_oms::order_fsm::OrderFsmUpdateInput {
            exchange_order_id: Some("ex-revoke-99"),
            next_state: arb_oms::order_fsm::OrderLifecycleState::Open,
            reported_cum_filled: Decimal::ZERO,
            reported_avg_px: Decimal::ZERO,
            reported_cum_fee_usd: Decimal::ZERO,
            event_ts_ms: now_ms,
        },
    );

    // 下发收回租约同步包：assigned_leases = []、account_credentials = {}（空字典）、binance_key = None + RevokeStrategyLease
    let revoke_sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "w-wakeup".into(),
        status: WorkerNodeStatus::Online,
        config_version: 3,
        node_lease_epoch: 4,
        lease_expires_at_ms: now_ms + 30_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: Vec::new(),
        pending_sim_scenarios: Vec::new(),
        control_commands: vec![WorkerControlCommand::RevokeStrategyLease {
            command_id: Uuid::new_v4(),
            instance_id: "inst-revoke-target".into(),
            revoked_lease_epoch: 3,
            cancel_resting_orders: true,
            reason: "Rebalance revoke".into(),
        }],
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "paper".into(),
            feed_mode: "simulated".into(),
            binance_key: None,
            binance_secret: None,
            account_credentials: BTreeMap::new(), // 空字典必须擦空全部已吊销子账户内存私钥！
            ..Default::default()
        }),
    };
    let (r_sync, r_meta) =
        parse_sync_response_metadata(serde_json::to_value(&revoke_sync).unwrap()).unwrap();
    assert!(apply_authenticated_full_sync(&agent_cfg, &node, r_sync, r_meta).await);

    assert!(
        spy.cancel_saw_valid_sub_key.load(Ordering::SeqCst),
        "RevokeStrategyLease MUST cancel resting orders BEFORE erasing subaccount credentials"
    );
    assert!(
        node.credential_vault
            .credential_for_account("bn-revoke-sub")
            .is_none()
            && node.credential_vault.list_sub_accounts().is_empty(),
        "Empty account_credentials map MUST erase all revoked subaccount private keys after cancel completes"
    );
    assert!(
        node.credential_vault.get().binance_key.is_none(),
        "Revoked default pool key MUST be wiped after cancel completes"
    );

    // === 3. 围栏期 leased_instances 为空时，ReduceOnlyExit 回退 fenced_position_account_routing 放行进入 escape_exec_tx ===
    active_lease.instance_id = "inst-fenced-exit".into();
    node.credential_vault.sync_sub_accounts(HashMap::from([(
        "bn-escape-sub".into(),
        SubAccountCredential {
            account_id: "bn-escape-sub".into(),
            exchange: ExchangeId::Binance,
            is_testnet: false,
            api_key: "bn-escape-sub-key".into(),
            api_secret: "bn-escape-sub-sec".into(),
            passphrase: String::new(),
            clock_offset_ms: 0,
        },
    )]));
    node.record_fenced_position_routing_binding(
        Some("inst-fenced-exit"),
        ExchangeId::Binance,
        "SOL/USDT",
        "bn-escape-sub",
    );
    node.portfolio.replace_account_perp_positions(
        "bn-escape-sub",
        ExchangeId::Binance,
        HashMap::from([("SOL/USDT".into(), dec!(1.5))]),
    );
    // 模拟围栏期：leased_instances 为空 vec![] 且新开仓暂停，逃生允许
    node.set_leased_instances(Vec::new());
    node.set_new_entries_paused(true);
    node.set_escape_exits_allowed(true);
    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Perp,
        dec!(99.95),
        dec!(100.00),
        Utc::now().timestamp_millis(),
    ));

    let fenced_exit_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantVolBreakout,
        route_key: "quant_vol_breakout_exit:SOL/USDT:binance".into(),
        summary: "Fenced ReduceOnlyExit".into(),
        raw_spread_bps: Decimal::ZERO,
        estimated_cost_bps: dec!(5),
        factor_score_bps: Decimal::ZERO,
        edge_estimate: None,
        notional_usd: dec!(150),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Sell,
            expected_price: dec!(99.95),
            quantity: dec!(1.5),
            client_order_id: None,
            reduce_only: true,
        }],
        detected_at_ms: Utc::now().timestamp_millis(),
        intent_kind: OpportunityIntentKind::ReduceOnlyExit,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    assert!(
        node.dispatch_opportunity_and_wait(fenced_exit_opp).await,
        "Fenced ReduceOnlyExit MUST NOT be dropped when leased_instances is empty"
    );
    let esc_obs = spy.escape_exit_observed_keys_and_lev.lock().clone();
    assert_eq!(esc_obs.len(), 1);
    assert_eq!(
        esc_obs[0].0.as_deref(),
        Some("bn-escape-sub-key"),
        "Fenced ReduceOnlyExit MUST route to original subaccount via fenced_position_account_routing"
    );

    // === 4. 验证 sync_account_fee_overrides 同时生效于本地费率查询与 LiveRestExecutor ===
    node.sync_account_fee_overrides(vec![AccountFeeOverride {
        account_id: "bn-escape-sub".into(),
        exchange: ExchangeId::Binance,
        spot_maker_bps: Some(dec!(1.5)),
        spot_taker_bps: Some(dec!(3.0)),
        perp_maker_bps: Some(dec!(0.0)),
        perp_taker_bps: Some(dec!(1.7)),
        symbol_overrides: Vec::new(),
        platform_token_fee_discount: true,
    }]);
    assert_eq!(
        node.effective_leg_fee_bps(
            Some("bn-escape-sub"),
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            false
        ),
        dec!(1.7)
    );
}

#[tokio::test]
async fn r3_ambiguous_escrow_rejects_zero_price_and_hyperliquid_order_updates_and_never_reinjects_limit_px()
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 本地模拟网关：`/info` (`meta`) 返回 200 合约元数据使 Hyperliquid 正常签名发往 `/exchange`，而 `/exchange` 返回 503 触发真实 `Ambiguous` 托管！
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            let n = s.read(&mut buf).await.unwrap_or(0);
            let req_text = String::from_utf8_lossy(&buf[..n]);
            let (status_line, body) = if req_text.contains("POST /info") {
                (
                    "HTTP/1.1 200 OK",
                    r#"{"universe":[{"name":"BTC","szDecimals":3}]}"#,
                )
            } else {
                (
                    "HTTP/1.1 503 Service Unavailable",
                    r#"{"error":"upstream 503 gateway timeout"}"#,
                )
            };
            let resp = format!(
                "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = s.write_all(resp.as_bytes()).await;
        }
    });

    let now_ms = Utc::now().timestamp_millis();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = ExecutionMode::Live;
    cfg.exchanges.hyperliquid.enabled = true;
    cfg.exchanges.hyperliquid.perp_rest_url = format!("http://{}", addr);
    cfg.exchanges.hyperliquid.spot_rest_url = format!("http://{}", addr);
    let node = WorkerExecutionNode::from_system_config(cfg);
    struct NoopLevSetter;
    #[async_trait]
    impl VenueLeverageSetter for NoopLevSetter {
        async fn set_target_leverage(
            &self,
            _base_url: &str,
            _cred: &SubAccountCredential,
            _exchange: ExchangeId,
            _symbol: &str,
            _target: Decimal,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }
    node.install_custom_leverage_setter(Arc::new(NoopLevSetter));
    node.fencer.acquire_or_renew_monotonic(1, 60_000);
    node.set_cluster_secret("r3-hl-escrow-secret-key-0123456789");

    let sub_acc = "hl-live-sub-r3";
    node.catalog.upsert_spec(InstrumentSpec {
        exchange: ExchangeId::Hyperliquid,
        symbol: "BTC/USDT".to_string(),
        instrument: InstrumentType::Perp,
        base_asset: "BTC".to_string(),
        quote_asset: "USDT".to_string(),
        price_tick: dec!(1.0),
        qty_step: dec!(0.001),
        min_qty: dec!(0.001),
        min_notional_usd: dec!(10),
        contract_multiplier: Decimal::ONE,
        funding_interval_hours: 1,
        deposit_enabled: true,
        withdraw_enabled: true,
        quote_deposit_enabled: true,
        quote_withdraw_enabled: true,
    });
    node.store.update_book(make_l2_book(
        ExchangeId::Hyperliquid,
        "BTC/USDT",
        InstrumentType::Perp,
        dec!(94_995),
        dec!(95_000),
        now_ms,
    ));
    node.store.update_book(make_l2_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        dec!(0.9999),
        dec!(1.0001),
        now_ms,
    ));

    // 注入有效 EmpiricalCostTable 与合法的非主钱包 Agent 子私钥 + 独立主钱包地址
    let mut vs = ValidationStore::new();
    let mut obs = Vec::new();
    for side in [Side::Buy, Side::Sell] {
        for i in 0..25i64 {
            obs.push(CostObservation {
                key: CostBucketKey::new(
                    ExchangeId::Hyperliquid,
                    "BTC/USDT",
                    InstrumentType::Perp,
                    side,
                    OrderType::IocLimit,
                    NotionalBucket::Medium500,
                ),
                timestamp_ms: now_ms - 5_000 + i,
                explicit_fee_bps: dec!(3.5),
                half_spread_bps: dec!(1.0),
                vwap_impact_bps: dec!(0.5),
                realization_slippage_bps: dec!(0.5),
                fx_drag_bps: Decimal::ZERO,
            });
        }
    }
    let mut tbl =
        EmpiricalCostTable::from_observations("hl_r3_cost_v1", now_ms + 60_000, 20, &obs);
    tbl.provenance = Some(CostTableProvenance {
        origin: CostTableOrigin::LiveExecutionHarvest,
        harvest_run_id: Uuid::new_v4(),
        source_execution_count: obs.len() as u64,
        source_execution_ids_sha256: format!("sha256:{}", "1".repeat(64)),
        harvested_at_ms: now_ms - 1_000,
        conservative_multiplier: Decimal::ONE,
        source_dataset_fidelity: Some(DataFidelity::RawL2),
        dataset_capture_chain_hmac: Some(format!("hmac-sha256:{}", "2".repeat(64))),
        server_seal_hmac: format!("hmac-sha256:{}", "3".repeat(64)),
    });
    vs.register_cost_table(tbl).unwrap();
    node.sync_validation_store(vs);

    let agent_priv = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    let master_wallet = "0x1111111111111111111111111111111111111111";
    let cand = KlineStrategyCandidate {
        strategy_id: "cand-hl-btc-r3".to_string(),
        title_zh: "BTC/USDT".to_string(),
        family: LabStrategyFamily::FundingCarryTrend,
        symbols: vec!["BTC/USDT".to_string()],
        timeframe: KlineTimeframe::H1,
        params: StrategyParamSpec::FundingCarryTrend {
            ma_bars: 8,
            trend_ema: 10,
            max_abs_hourly_rate: dec!(0.005),
            sl_atr: dec!(2.0),
        },
    };
    let mut seal = KlineLiveAdmissionSeal {
        source_strategy_id: cand.strategy_id.clone(),
        family_key: cand.family.as_key().to_string(),
        timeframe: "1h".to_string(),
        venue: ExchangeId::Hyperliquid,
        symbol: "BTC/USDT".to_string(),
        candidate_json: serde_json::to_string(&cand).unwrap(),
        kline_code_sha256: kline_screening_code_fingerprint(),
        kline_params_sha256: cand.compute_params_sha256(),
        screening_run_id: "run-hl-r3-escrow".into(),
        gates_passed: 6,
        passed_all_six: true,
        oos_net_return_pct: dec!(24.0),
        oos_max_drawdown_pct: dec!(3.0),
        oos_sharpe: dec!(2.5),
        oos_trades: 30,
        max_notional_usd: dec!(1_500),
        anchor_bar_close_ms: now_ms - 3_600_000,
        sealed_at_ms: now_ms - 10_000,
        valid_until_ms: now_ms + 3_600_000,
        server_seal_hmac: String::new(),
    };
    seal.sign_hmac_sha256("inst-hl-r3", "r3-hl-escrow-secret-key-0123456789");
    let hl_lease = StrategyAssignmentLease {
        instance_id: "inst-hl-r3".into(),
        strategy_name: "HL R3 Escrow".into(),
        archetype_key: "quant_mtf_trend_trailing".into(),
        stage_key: "production_live".into(),
        assigned_node_id: Some("w-hl-r3".into()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Hyperliquid,
        lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        symbols: vec!["BTC/USDT".into()],
        account_ids: vec![sub_acc.into()],
        allowed_exchanges: vec![ExchangeId::Hyperliquid],
        symbol_routing_rules: Vec::new(),
        primary_exchange: Some(ExchangeId::Hyperliquid),
        target_exchanges: vec![ExchangeId::Hyperliquid],
        depth_tier_key: "l2_top5".into(),
        min_net_spread_bps: dec!(5),
        order_notional_usd: dec!(950),
        allocated_capital_usd: dec!(5_000),
        enabled: true,
        max_loss_usd: dec!(500),
        remaining_loss_budget_usd: Some(dec!(500)),
        target_leverage: dec!(5),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: Some("hl_r3_cost_v1".into()),
        kline_live_seal: Some(seal),
        claimed_accounts: BTreeMap::from([("hyperliquid:BTC/USDT".into(), sub_acc.into())]),
    };
    let sync_init = WorkerCommandSyncResponse {
        ok: true,
        node_id: "w-hl-r3".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: now_ms + 60_000,
        lease_ttl_remaining_ms: 60_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![hl_lease],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "live".into(),
            feed_mode: "simulated".into(),
            hydrated_accounts: vec![arb_types::HydratedAccountBalance {
                account_id: sub_acc.into(),
                exchange: ExchangeId::Hyperliquid,
                spot_balances: BTreeMap::from([("USDC".into(), dec!(20_000))]),
                perp_collateral_usd: dec!(20_000),
                perp_wallet_balance_usd: Some(dec!(20_000)),
                perp_equity_usd: Some(dec!(20_000)),
                perp_positions: BTreeMap::new(),
                perp_entry_prices: BTreeMap::new(),
                perp_used_margins_usd: BTreeMap::new(),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: now_ms,
            }],
            account_credentials: BTreeMap::from([(
                sub_acc.into(),
                arb_types::LeasedAccountCredentials {
                    account_id: sub_acc.into(),
                    exchange: ExchangeId::Hyperliquid,
                    is_testnet: false,
                    api_key: master_wallet.into(),
                    api_secret: agent_priv.into(),
                    passphrase: String::new(),
                    clock_offset_ms: 0,
                    privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
                },
            )]),
            verified_perps: vec![(
                "inst-hl-r3".into(),
                ExchangeId::Hyperliquid,
                "BTC/USDT".into(),
            )],
            verified_perp_accounts: vec![(
                "inst-hl-r3".into(),
                ExchangeId::Hyperliquid,
                "BTC/USDT".into(),
                sub_acc.into(),
            )],
            validation_store: (*node.validation_store()).clone(),
            ..Default::default()
        }),
    };
    apply_control_plane_sync(&node, &sync_init);
    node.set_new_entries_paused(false);

    let hl_cid = "hl-ambig-coid-r3";
    let hl_cloid = node
        .live_executor
        .register_hyperliquid_cloid(hl_cid, now_ms);
    let hl_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantMtfTrendTrailing,
        route_key: "kline_oms:inst-hl-r3:hyperliquid:1h:BTC/USDT".into(),
        summary: "hl ambig".into(),
        raw_spread_bps: dec!(85),
        estimated_cost_bps: dec!(12),
        factor_score_bps: dec!(73),
        edge_estimate: None,
        notional_usd: dec!(950),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Hyperliquid,
            symbol: "BTC/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            expected_price: dec!(95_000),
            quantity: dec!(0.01),
            client_order_id: Some(hl_cid.to_string()),
            reduce_only: false,
        }],
        detected_at_ms: now_ms,
        intent_kind: OpportunityIntentKind::Entry,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    assert!(node.dispatch_opportunity_and_wait(hl_opp).await);
    assert_eq!(node.escrowed_ambiguous_plans_count(), 1);

    // Hyperliquid `orderUpdates` 推送 `0x...` `cloid` 且 `avg_fill_price == 0`（或 `CANCELED` `filled_qty == 0`）：
    // 必须先将 `0x...` `cloid` 还原为 `hl_cid`，并严格返回 `false` 保持冻结，绝不释放锁，也绝不拿 `req.limit_price` 伪造 `OrderUpdate` 二次注入 `LiveRestExecutor`！
    assert!(!node.handle_terminal_ws_order_for_ambiguous_escrow(
        &hl_cloid,
        dec!(0.01),
        Decimal::ZERO,
        Decimal::ZERO,
        now_ms + 50,
    ));
    assert!(!node.handle_terminal_ws_order_for_ambiguous_escrow(
        &hl_cloid,
        Decimal::ZERO,
        Decimal::ZERO,
        Decimal::ZERO,
        now_ms + 60,
    ));
    assert_eq!(node.escrowed_ambiguous_plans_count(), 1);
    assert_eq!(
        node.portfolio
            .perp_position_for_account(sub_acc, ExchangeId::Hyperliquid, "BTC/USDT"),
        Decimal::ZERO,
        "ambiguous_escrow MUST NEVER fabricate OrderUpdate with req.limit_price into LiveRestExecutor"
    );
}

#[tokio::test]
async fn r3_boot_crash_wal_readonly_probe_fullsync_alignment_and_persisted_degraded_routing_restore()
{
    let tmp_dir = std::env::temp_dir().join(format!("arb_r3_worker_boot_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let wal_path = tmp_dir.join("worker_r3_boot.redb");

    // 1. 崩溃前写入 10x 杠杆开仓 WAL + 一个持久化 `Degraded` 孤腿持仓（带独立子账户 `bb-fenced-sub`）
    let crash_ts: i64 = 1_765_000_100_000;
    {
        let cfg1 = SystemConfig {
            execution_mode: ExecutionMode::Live,
            ..Default::default()
        };
        let node1 = WorkerExecutionNode::try_new_with_wal_path(
            arb_config::ConfigManager::new_in_memory(cfg1),
            Some(&wal_path),
        )
        .unwrap();
        node1
            .position_mgr
            .register_degraded_orphan_leg(arb_oms::positions::DegradedOrphanLegRegistration {
                position_id: Uuid::new_v4(),
                opening_strategy_id: Some("inst-fenced-deg".into()),
                scoped_accounts: BTreeMap::from([(ExchangeId::Bybit, "bb-fenced-sub".into())]),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::SpatialTakerTaker,
                route_key: "degraded_orphan:spatial:SOL/USDT".into(),
                exchange: ExchangeId::Bybit,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                remaining_base_qty: dec!(5.0),
                entry_price: dec!(180),
                notional_usd: dec!(900),
                opened_at_ms: crash_ts - 1_000,
            });
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-10x-open".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::QuantOfiLeadLag,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "quant_ofi:BTC/USDT:binance:long".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::from([(ExchangeId::Binance, "bn-hydrated-sub".into())]),
                legs: vec![OrderRequest {
                    client_order_id: "crashed-open-10x".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(95_000)),
                    decision_expected_price: Some(dec!(95_000)),
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: dec!(10),
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();
    }

    // 2. 重启节点：验证从 `redb` 恢复 `Degraded` 孤腿后，局部 `Reduce-Only` 风控冻结与 `fenced_position_account_routing` 均已自动就绪！
    let mut cfg2 = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    cfg2.exchanges.astralx.enabled = true;
    let node2 = WorkerExecutionNode::try_new_with_wal_path(
        arb_config::ConfigManager::new_in_memory(cfg2),
        Some(&wal_path),
    )
    .unwrap();
    assert!(
        node2.risk_engine.is_scope_frozen_reduce_only(
            Some("bb-fenced-sub"),
            ExchangeId::Bybit,
            "SOL/USDT"
        ),
        "Worker restart MUST restore Reduce-Only freeze for Degraded orphan leg from redb"
    );

    // 模拟 `apply_authenticated_full_sync` 权威快照已包含崩溃前成交（+1.0 BTC，`synced_at_ms = crash_ts + 500`）
    struct ReadonlyProbeMockExec;
    #[async_trait::async_trait]
    impl ExchangeExecutor for ReadonlyProbeMockExec {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            panic!("single-leg open intent must not dispatch flatten order: leg {leg_index} {req:?}");
        }
        async fn reconcile_ambiguous_order(
            &self,
            _req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            panic!("boot WAL recovery MUST call probe_order_progress, never settling reconcile_ambiguous_order!");
        }
        async fn probe_order_progress(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            Some(MakerOrderProgress {
                exchange_order_id: "bn-ex-10x".into(),
                filled_qty: req.quantity,
                avg_fill_price: dec!(95_000),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            })
        }
    }
    node2.install_custom_executor(Arc::new(ReadonlyProbeMockExec));

    let agent_cfg = WorkerAgentConfig {
        node_id: "worker-r3-test".into(),
        hostname: "localhost".into(),
        region: "ap-southeast-1".into(),
        zone: "ap-southeast-1a".into(),
        control_url: "http://127.0.0.1:9".into(),
        cluster_secret: "r3-test-cluster-secret-key-0123456789".into(),
        listen_addr: "127.0.0.1:9091".into(),
        worker_shards: 4,
        tags: Vec::new(),
    };
    let rt_sync = WorkerRuntimeConfigSync {
        execution_mode: "live".into(),
        feed_mode: "live".into(),
        hydrated_accounts: vec![arb_types::HydratedAccountBalance {
            account_id: "bn-hydrated-sub".into(),
            exchange: ExchangeId::Binance,
            spot_balances: BTreeMap::new(),
            perp_collateral_usd: dec!(10_500),
            perp_wallet_balance_usd: Some(dec!(20_000)),
            perp_equity_usd: Some(dec!(20_000)),
            perp_positions: BTreeMap::from([("BTC/USDT".into(), dec!(1.0))]),
            perp_entry_prices: BTreeMap::from([("BTC/USDT".into(), dec!(95_000))]),
            perp_used_margins_usd: BTreeMap::new(),
            synced_order_filled_qty: BTreeMap::from([
                ("cid:crashed-open-10x".into(), dec!(1.0)),
                ("oid:bn-ex-10x".into(), dec!(1.0)),
            ]),
            synced_at_ms: crash_ts + 500,
        }],
        ..Default::default()
    };
    let sync_pkt = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-r3-test".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: crash_ts + 30_000,
        lease_ttl_remaining_ms: 15_000,
        drain_requested: false,
        assigned_leases: Vec::new(),
        pending_sim_scenarios: Vec::new(),
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        runtime_config: Some(rt_sync),
        control_commands: Vec::new(),
    };
    assert!(
        arb_worker::agent::apply_authenticated_full_sync(
            &agent_cfg,
            &node2,
            sync_pkt,
            arb_worker::agent::SyncedControlMetadata::default(),
        )
        .await
    );

    // 核心不变量断言：已水合 +1.0 BTC 权威快照绝不被二次叠加成 +2.0 BTC，可用保证金严格保持 $10,500（零 1x 抽干）！
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("bn-hydrated-sub", ExchangeId::Binance, "BTC/USDT"),
        dec!(1.0),
        "Boot WAL recovery after fresh FullSync MUST keep +1.0 BTC, never +2.0 BTC phantom doubling"
    );
    assert_eq!(
        node2
            .portfolio
            .available_perp_collateral_for_account("bn-hydrated-sub", ExchangeId::Binance, "USDT"),
        dec!(10_500)
    );
    assert_eq!(
        node2.portfolio.perp_position_entry_price_for_account(
            "bn-hydrated-sub",
            ExchangeId::Binance,
            "BTC/USDT"
        ),
        Some(dec!(95_000))
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

/// R4 终审对抗回归（第 3 组）：
/// 1) 默认主账户池（`scoped_accounts` 为空）通过 `hydrated_exchange_sync_ts` 识别已入快照头寸，绝不 `+100%` 双倍记账；
/// 2) 启动期现场撤单才终态成交的驻留单（`settled_during_boot_cancel = true`）即便 `last_sync_ts > dispatched_at_ms` 也绝不漏记；
/// 3) 水合 `perp_used_margins_usd` + `Entry` 孤腿恢复新发补平单遇 `AmbiguousTimeout` 时自动反查确认成交，实仓归 `0` 且 `1:1` 释放真实占用保证金！
#[tokio::test]
async fn r4_boot_crash_wal_default_pool_resting_cancel_and_used_margin_ambiguous_flatten_conserve_1_to_1()
{
    let tmp_dir = std::env::temp_dir().join(format!("arb_r4_worker_wal_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let wal_path = tmp_dir.join("worker_r4_boot.redb");
    let crash_ts: i64 = 1_780_000_200_000;

    // 写入 3 条未决 Crash-WAL 意图：
    // (A) 默认主池（无 scoped_accounts）单腿 1.0 BTC（已在 FullSync 中）；
    // (B) 驻留单 0.5 ETH（启动现场 cancel_order_progress_readonly 才成交终态）；
    // (C) 双腿跨所 Entry 孤腿（Binance 1.0 BTC 10x 已成交水合 $9,500 占用保证金，Okx 0 成交，恢复补平单首次返回 AmbiguousTimeout 再反查确认成交）。
    {
        let mut cfg1 = SystemConfig {
            execution_mode: ExecutionMode::Live,
            ..Default::default()
        };
        cfg1.exchanges.binance.perp_taker_fee_bps = Decimal::ZERO;
        cfg1.exchanges.bybit.perp_maker_fee_bps = Some(Decimal::ZERO);
        cfg1.exchanges.bybit.perp_taker_fee_bps = Decimal::ZERO;
        let node1 = WorkerExecutionNode::try_new_with_wal_path(
            arb_config::ConfigManager::new_in_memory(cfg1),
            Some(&wal_path),
        )
        .unwrap();

        // (A) 默认主池（`scoped_accounts: BTreeMap::new()`）
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-default-pool".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::QuantOfiLeadLag,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "quant_ofi:BTC/USDT:okx:long".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::new(),
                legs: vec![OrderRequest {
                    client_order_id: "r4-default-pool-btc".into(),
                    exchange: ExchangeId::Okx,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(95_000)),
                    decision_expected_price: Some(dec!(95_000)),
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: dec!(10),
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();

        // (B) 启动期驻留撤单才成交的单腿委托（Bybit 子账户 `bb-resting-sub`）
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-resting-cancel".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::QuantAdaptiveGrid,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "quant_grid:ETH/USDT:bybit:long".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::from([(ExchangeId::Bybit, "bb-resting-sub".into())]),
                legs: vec![OrderRequest {
                    client_order_id: "r4-resting-eth".into(),
                    exchange: ExchangeId::Bybit,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::PostOnly,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(3_000)),
                    decision_expected_price: Some(dec!(3_000)),
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: dec!(5),
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();

        // (C) 双腿开仓孤腿（Binance `bn-orphan-sub` 1.0 BTC 10x 满成，Bybit `bb-resting-sub` 0 成交）
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-orphan-10x".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::PerpSpatialTaker,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "perp_spatial:BTC/USDT:binance->bybit".into(),
                expected_legs_count: 2,
                scoped_accounts: BTreeMap::from([
                    (ExchangeId::Binance, "bn-orphan-sub".into()),
                    (ExchangeId::Bybit, "bb-resting-sub".into()),
                ]),
                legs: vec![
                    OrderRequest {
                        client_order_id: "r4-orphan-leg0-bn".into(),
                        exchange: ExchangeId::Binance,
                        symbol: "BTC/USDT".into(),
                        instrument: InstrumentType::Perp,
                        side: Side::Buy,
                        order_type: OrderType::IocLimit,
                        quantity: dec!(1.0),
                        limit_price: Some(dec!(95_000)),
                        decision_expected_price: Some(dec!(95_000)),
                        is_rollback: false,
                        reduce_only: false,
                        effective_leverage: dec!(10),
                    },
                    OrderRequest {
                        client_order_id: "r4-orphan-leg1-bb".into(),
                        exchange: ExchangeId::Bybit,
                        symbol: "BTC/USDT".into(),
                        instrument: InstrumentType::Perp,
                        side: Side::Sell,
                        order_type: OrderType::IocLimit,
                        quantity: dec!(1.0),
                        limit_price: Some(dec!(95_050)),
                        decision_expected_price: Some(dec!(95_050)),
                        is_rollback: false,
                        reduce_only: false,
                        effective_leverage: dec!(10),
                    },
                ],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();
    }

    struct R4BootWalMockExec {
        crash_ts: i64,
        ambiguous_flatten_reconciled: AtomicBool,
    }

    #[async_trait::async_trait]
    impl ExchangeExecutor for R4BootWalMockExec {
        async fn probe_order_progress(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            match req.client_order_id.as_str() {
                "r4-default-pool-btc" | "r4-orphan-leg0-bn" => Some(MakerOrderProgress {
                    exchange_order_id: format!("oid-{}", req.client_order_id),
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(95_000),
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 40),
                }),
                "r4-orphan-leg1-bb" => Some(MakerOrderProgress {
                    exchange_order_id: "oid-leg1-zero".into(),
                    filled_qty: Decimal::ZERO,
                    avg_fill_price: Decimal::ZERO,
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 45),
                }),
                "r4-resting-eth" => Some(MakerOrderProgress {
                    exchange_order_id: "oid-resting-eth".into(),
                    filled_qty: Decimal::ZERO,
                    avg_fill_price: Decimal::ZERO,
                    is_terminal: false,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 10),
                }),
                _ => None,
            }
        }

        async fn cancel_order_progress_readonly(
            &self,
            req: &OrderRequest,
            exchange_order_id: &str,
        ) -> Option<MakerOrderProgress> {
            assert_eq!(req.client_order_id, "r4-resting-eth");
            Some(MakerOrderProgress {
                exchange_order_id: exchange_order_id.to_string(),
                filled_qty: dec!(0.5),
                avg_fill_price: dec!(3_000),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: vec!["bb-cancel-fill-1".into()],
                venue_updated_at_ms: None,
            })
        }

        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            // 新发 Entry 孤腿补平卖单遭遇网关超时 AmbiguousTimeout -> 触发 reconcile_new_recovery_order_leg 反查！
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
                quote_to_usd_fx: Some(Decimal::ONE),
                success: false,
                is_rollback: true,
                certainty: OrderDeliveryCertainty::AmbiguousTimeout,
                exchange_order_id: None,
                error: Some("504 timeout during boot orphan flatten".into()),
                latency_us: 500,
                execution_microstructure: None,
            }
        }

        async fn reconcile_ambiguous_order(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            assert!(req.is_rollback && req.reduce_only && req.side == Side::Sell);
            self.ambiguous_flatten_reconciled
                .store(true, Ordering::SeqCst);
            Some(MakerOrderProgress {
                exchange_order_id: "bn-flatten-confirmed-1".into(),
                filled_qty: dec!(1.0),
                avg_fill_price: dec!(95_000),
                is_terminal: true,
                reported_fee: Some(Decimal::ZERO),
                reported_fee_asset: Some("USDT".into()),
                trade_ids: vec!["bn-flat-tid-1".into()],
                venue_updated_at_ms: Some(self.crash_ts + 9_000),
            })
        }
    }

    let mut cfg2 = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    cfg2.exchanges.binance.perp_taker_fee_bps = Decimal::ZERO;
    cfg2.exchanges.bybit.perp_maker_fee_bps = Some(Decimal::ZERO);
    cfg2.exchanges.bybit.perp_taker_fee_bps = Decimal::ZERO;
    let node2 = WorkerExecutionNode::try_new_with_wal_path(
        arb_config::ConfigManager::new_in_memory(cfg2),
        Some(&wal_path),
    )
    .unwrap();
    let mock_exec = Arc::new(R4BootWalMockExec {
        crash_ts,
        ambiguous_flatten_reconciled: AtomicBool::new(false),
    });
    node2.install_custom_executor(mock_exec.clone());

    let agent_cfg = WorkerAgentConfig {
        node_id: "worker-r4-test".into(),
        hostname: "localhost".into(),
        region: "ap-southeast-1".into(),
        zone: "ap-southeast-1a".into(),
        control_url: "http://127.0.0.1:9".into(),
        cluster_secret: "r4-test-cluster-secret-key-0123456789".into(),
        listen_addr: "127.0.0.1:9091".into(),
        worker_shards: 4,
        tags: Vec::new(),
    };
    let rt_sync = WorkerRuntimeConfigSync {
        execution_mode: "live".into(),
        feed_mode: "live".into(),
        hydrated_accounts: vec![
            // (A) OKX 默认主账户：已包含 +1.0 BTC，`synced_at_ms = crash_ts + 6_000 > venue_updated_at_ms`
            arb_types::HydratedAccountBalance {
                account_id: "primary-okx".into(),
                exchange: ExchangeId::Okx,
                spot_balances: BTreeMap::new(),
                perp_collateral_usd: dec!(10_500),
                perp_wallet_balance_usd: Some(dec!(20_000)),
                perp_equity_usd: Some(dec!(20_000)),
                perp_positions: BTreeMap::from([("BTC/USDT".into(), dec!(1.0))]),
                perp_entry_prices: BTreeMap::from([("BTC/USDT".into(), dec!(95_000))]),
                perp_used_margins_usd: BTreeMap::from([("BTC/USDT".into(), dec!(9_500))]),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: crash_ts + 6_000,
            },
            // (B) Bybit 子账户：FullSync 发生在启动撤单之前（当时驻留单尚未成交，实仓为空）
            arb_types::HydratedAccountBalance {
                account_id: "bb-resting-sub".into(),
                exchange: ExchangeId::Bybit,
                spot_balances: BTreeMap::new(),
                perp_collateral_usd: dec!(10_000),
                perp_wallet_balance_usd: Some(dec!(10_000)),
                perp_equity_usd: Some(dec!(10_000)),
                perp_positions: BTreeMap::new(),
                perp_entry_prices: BTreeMap::new(),
                perp_used_margins_usd: BTreeMap::new(),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: crash_ts + 2_000,
            },
            // (C) Binance 孤腿子账户：已水合 +1.0 BTC 与权威 `perp_used_margins_usd = $9,500`，可用保证金 $10,500
            arb_types::HydratedAccountBalance {
                account_id: "bn-orphan-sub".into(),
                exchange: ExchangeId::Binance,
                spot_balances: BTreeMap::new(),
                perp_collateral_usd: dec!(10_500),
                perp_wallet_balance_usd: Some(dec!(20_000)),
                perp_equity_usd: Some(dec!(20_000)),
                perp_positions: BTreeMap::from([("BTC/USDT".into(), dec!(1.0))]),
                perp_entry_prices: BTreeMap::from([("BTC/USDT".into(), dec!(95_000))]),
                perp_used_margins_usd: BTreeMap::from([("BTC/USDT".into(), dec!(9_500))]),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: crash_ts + 6_000,
            },
        ],
        ..Default::default()
    };
    let sync_pkt = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-r4-test".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: crash_ts + 60_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        assigned_leases: Vec::new(),
        pending_sim_scenarios: Vec::new(),
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        runtime_config: Some(rt_sync),
        control_commands: Vec::new(),
    };
    assert!(
        arb_worker::agent::apply_authenticated_full_sync(
            &agent_cfg,
            &node2,
            sync_pkt,
            arb_worker::agent::SyncedControlMetadata::default(),
        )
        .await
    );

    // 断言 (A)：默认主池识别 `hydrated_exchange_sync_ts`，严格保持 +1.0 BTC（零 +100% 翻倍）！
    assert_eq!(
        node2.portfolio.perp_position(ExchangeId::Okx, "BTC/USDT"),
        dec!(1.0),
        "Default primary pool MUST honor hydrated_exchange_sync_ts without +100% double counting"
    );

    // 断言 (B)：启动现场撤单才成交的 0.5 ETH @ $3,000 (5x -> $300 保证金) 精确补记入账（零漏记）！
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("bb-resting-sub", ExchangeId::Bybit, "ETH/USDT"),
        dec!(0.5),
        "Resting order filled during boot cancel MUST NOT be skipped by dispatched_at_ms comparison"
    );
    assert_eq!(
        node2
            .portfolio
            .available_perp_collateral_for_account("bb-resting-sub", ExchangeId::Bybit, "USDT"),
        dec!(9_700),
        "0.5 ETH @ $3,000 (5x leverage) must lock exact $300 margin ($10,000 -> $9,700)"
    );

    // 断言 (C)：Entry 孤腿补平单遇 Ambiguous 经 reconcile_ambiguous_order 反查确认平掉 1.0 BTC，
    // 实仓精确归 0（绝不残存 +1.0 或反向 -1.0），且水合的 $9,500 `perp_used_margins_usd` 1:1 释放回可用保证金（$10,500 + $9,500 = $20,000）！
    assert!(
        mock_exec.ambiguous_flatten_reconciled.load(Ordering::SeqCst),
        "Entry orphan flatten encountering AmbiguousTimeout MUST invoke reconcile_new_recovery_order_leg"
    );
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("bn-orphan-sub", ExchangeId::Binance, "BTC/USDT"),
        Decimal::ZERO,
        "Flattened orphan leg MUST converge to exact 0.0 BTC"
    );
    assert_eq!(
        node2
            .portfolio
            .available_perp_collateral_for_account("bn-orphan-sub", ExchangeId::Binance, "USDT"),
        dec!(20_000),
        "Hydrated perp_used_margins_usd ($9,500) MUST release 1:1 back to available collateral ($10,500 -> $20,000)!"
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn r5_uta_single_pool_end_to_end_1_to_1_conservation_and_order_level_idempotent_wal_recovery()
{
    let tmp_dir = std::env::temp_dir().join(format!("arb_r5_worker_uta_wal_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let wal_path = tmp_dir.join("worker_r5_boot.redb");
    let crash_ts: i64 = 1_780_800_000_000;

    // 1. 崩溃前在 `redb` Crash-WAL 落盘 4 类过去净持仓猜测 `portfolio_holds_fill` 会出错的对抗意图：
    //    (a) OKX UTA `ReduceOnly` 平仓卖单（1.0 BTC @ $95,000）：快照已同步 `snap_filled = 1.0` 且实仓已平归 0 -> 补记必须为 0（绝不产生 -1.0 BTC 反向幽灵空头！）；
    //    (b) Bybit UTA 现货卖单（1.0 BTC @ $95,000）：快照已同步 `snap_filled = 1.0` 且 $95,000 已入现金池 -> 补记必须为 0（绝不双倍加钱至 $190,000！）；
    //    (c) Binance 网格多批加仓单（已有 +2.0 BTC 底仓）：新挂单在快照时刻仅成交 `snap_filled = 0.2`，终态总成 `0.5` -> 精确补记差额 `+0.3`（总仓 `+2.3 BTC`，绝不被 `cur(2.0) >= 0.5` 吞掉！）；
    //    (d) Binance 未进近期挂单列表的驻留单：崩溃前已成 `pre_cancel = 0.2`（`venue_updated_at_ms < last_sync_ts` 已入快照 +0.2 ETH），启动撤单期间新增成交 `boot_delta = 0.3` -> 精确补记 `+0.3 ETH`（总仓 `+0.5 ETH`）！
    let exit_pos_id = Uuid::new_v4();
    {
        let mut cfg1 = SystemConfig {
            execution_mode: ExecutionMode::Live,
            ..Default::default()
        };
        cfg1.exchanges.okx.perp_taker_fee_bps = Decimal::ZERO;
        cfg1.exchanges.bybit.taker_fee_bps = Decimal::ZERO;
        cfg1.exchanges.binance.perp_maker_fee_bps = Some(Decimal::ZERO);
        cfg1.exchanges.binance.perp_taker_fee_bps = Decimal::ZERO;
        let node1 = WorkerExecutionNode::try_new_with_wal_path(
            arb_config::ConfigManager::new_in_memory(cfg1),
            Some(&wal_path),
        )
        .unwrap();

        // (a) OKX ReduceOnly exit leg
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-okx-exit".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::QuantOfiLeadLag,
                exit_plan: None,
                is_exit_intent: true,
                target_position_id: Some(exit_pos_id),
                route_key: "quant_ofi:BTC/USDT:okx:exit".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::from([(ExchangeId::Okx, "okx-exit-sub".into())]),
                legs: vec![OrderRequest {
                    client_order_id: "r5-okx-reduce-close-1".into(),
                    exchange: ExchangeId::Okx,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(95_000)),
                    decision_expected_price: Some(dec!(95_000)),
                    is_rollback: false,
                    reduce_only: true,
                    effective_leverage: dec!(10),
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();

        // (b) Bybit Spot Sell leg
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-bb-spotsell".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::PerpBasisMeanReversion,
                exit_plan: None,
                is_exit_intent: true,
                target_position_id: Some(Uuid::new_v4()),
                route_key: "basis:BTC/USDT:bybit:exit".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::from([(ExchangeId::Bybit, "bb-spot-sell-sub".into())]),
                legs: vec![OrderRequest {
                    client_order_id: "r5-bb-spot-sell-1".into(),
                    exchange: ExchangeId::Bybit,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(95_000)),
                    decision_expected_price: Some(dec!(95_000)),
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: Decimal::ONE,
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();

        // (c) Binance multi-batch grid order on top of existing +2.0 BTC position
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-bn-grid".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::QuantAdaptiveGrid,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "quant_grid:BTC/USDT:binance:long".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::from([(ExchangeId::Binance, "bn-grid-sub".into())]),
                legs: vec![OrderRequest {
                    client_order_id: "r5-bn-grid-add-1".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::PostOnly,
                    quantity: dec!(0.5),
                    limit_price: Some(dec!(95_000)),
                    decision_expected_price: Some(dec!(95_000)),
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: dec!(10),
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();

        // (d) Binance unmatched resting order with pre_cancel=0.2 (before sync) + boot_delta=0.3 (during boot cancel)
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-bn-split".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::QuantAdaptiveGrid,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "quant_grid:ETH/USDT:binance:long".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::from([(ExchangeId::Binance, "bn-split-sub".into())]),
                legs: vec![OrderRequest {
                    client_order_id: "r5-bn-split-eth-1".into(),
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::PostOnly,
                    quantity: dec!(0.5),
                    limit_price: Some(dec!(3_000)),
                    decision_expected_price: Some(dec!(3_000)),
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: dec!(5),
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();
    }

    struct R5WalIdempotencyMockExec {
        crash_ts: i64,
    }
    #[async_trait::async_trait]
    impl ExchangeExecutor for R5WalIdempotencyMockExec {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            panic!("R5 single-leg/exit cases must not dispatch unexpected orders: {leg_index} {req:?}");
        }
        async fn reconcile_ambiguous_order(
            &self,
            _req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            panic!("boot WAL recovery must use readonly probe");
        }
        async fn probe_order_progress(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            match req.client_order_id.as_str() {
                "r5-okx-reduce-close-1" => Some(MakerOrderProgress {
                    exchange_order_id: "okx-oid-close-1".into(),
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(95_000),
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 50),
                }),
                "r5-bb-spot-sell-1" => Some(MakerOrderProgress {
                    exchange_order_id: "bb-oid-sell-1".into(),
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(95_000),
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 50),
                }),
                "r5-bn-grid-add-1" => Some(MakerOrderProgress {
                    exchange_order_id: "bn-oid-grid-1".into(),
                    filled_qty: dec!(0.5),
                    avg_fill_price: dec!(95_000),
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 3_000),
                }),
                "r5-bn-split-eth-1" => Some(MakerOrderProgress {
                    exchange_order_id: "bn-oid-split-1".into(),
                    filled_qty: dec!(0.2),
                    avg_fill_price: dec!(3_000),
                    is_terminal: false,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 100),
                }),
                _ => None,
            }
        }
        async fn cancel_order_progress_readonly(
            &self,
            req: &OrderRequest,
            exchange_order_id: &str,
        ) -> Option<MakerOrderProgress> {
            assert_eq!(req.client_order_id, "r5-bn-split-eth-1");
            Some(MakerOrderProgress {
                exchange_order_id: exchange_order_id.to_string(),
                filled_qty: dec!(0.5),
                avg_fill_price: dec!(3_000),
                is_terminal: true,
                reported_fee: None,
                reported_fee_asset: None,
                trade_ids: Vec::new(),
                venue_updated_at_ms: None,
            })
        }
    }

    let mut cfg2 = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    cfg2.exchanges.okx.perp_taker_fee_bps = Decimal::ZERO;
    cfg2.exchanges.bybit.taker_fee_bps = Decimal::ZERO;
    cfg2.exchanges.binance.perp_maker_fee_bps = Some(Decimal::ZERO);
    cfg2.exchanges.binance.perp_taker_fee_bps = Decimal::ZERO;
    let node2 = WorkerExecutionNode::try_new_with_wal_path(
        arb_config::ConfigManager::new_in_memory(cfg2),
        Some(&wal_path),
    )
    .unwrap();
    node2.install_custom_executor(Arc::new(R5WalIdempotencyMockExec { crash_ts }));

    // 同时端到端水合真实 OKX 全仓 UTA 与 Bybit UTA 账户（均上报总钱包现金 $20,000 + 1.0 BTC 占用保证金 $9,500 -> 自由可用保证金 $10,500）
    let agent_cfg = WorkerAgentConfig {
        node_id: "worker-r5-test".into(),
        hostname: "localhost".into(),
        region: "ap-northeast-1".into(),
        zone: "ap-northeast-1a".into(),
        control_url: "http://127.0.0.1:9".into(),
        cluster_secret: "r5-test-cluster-secret-key-0123456789".into(),
        listen_addr: "127.0.0.1:9091".into(),
        worker_shards: 4,
        tags: Vec::new(),
    };
    let rt_sync = WorkerRuntimeConfigSync {
        execution_mode: "live".into(),
        feed_mode: "live".into(),
        hydrated_accounts: vec![
            // 端到端 OKX UTA：上报未扣除保证金的总钱包现金 $20,000 + 占用保证金 $9,500 -> 工作节点单池自由现金必须为 $10,500！
            arb_types::HydratedAccountBalance {
                account_id: "okx-uta-e2e".into(),
                exchange: ExchangeId::Okx,
                spot_balances: BTreeMap::from([("USDT".into(), dec!(20_000))]),
                perp_collateral_usd: dec!(10_500),
                perp_wallet_balance_usd: Some(dec!(20_000)),
                perp_equity_usd: Some(dec!(20_000)),
                perp_positions: BTreeMap::from([("BTC/USDT".into(), dec!(1.0))]),
                perp_entry_prices: BTreeMap::from([("BTC/USDT".into(), dec!(95_000))]),
                perp_used_margins_usd: BTreeMap::from([("BTC/USDT".into(), dec!(9_500))]),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: crash_ts + 2_000,
            },
            // 端到端 Bybit UTA：上报未扣除保证金的总钱包现金 $20,000 + 占用保证金 $9,500 -> 工作节点单池自由现金必须为 $10,500！
            arb_types::HydratedAccountBalance {
                account_id: "bybit-uta-e2e".into(),
                exchange: ExchangeId::Bybit,
                spot_balances: BTreeMap::from([("USDT".into(), dec!(20_000))]),
                perp_collateral_usd: dec!(10_500),
                perp_wallet_balance_usd: Some(dec!(20_000)),
                perp_equity_usd: Some(dec!(20_000)),
                perp_positions: BTreeMap::from([("BTC/USDT".into(), dec!(1.0))]),
                perp_entry_prices: BTreeMap::from([("BTC/USDT".into(), dec!(95_000))]),
                perp_used_margins_usd: BTreeMap::from([("BTC/USDT".into(), dec!(9_500))]),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: crash_ts + 2_000,
            },
            // (a) OKX ReduceOnly 平仓已入快照（实仓 0.0 BTC，现金 $20,000，OKX 净化后 clOrdId `r5okxreduceclose1` 已记 1.0）
            arb_types::HydratedAccountBalance {
                account_id: "okx-exit-sub".into(),
                exchange: ExchangeId::Okx,
                spot_balances: BTreeMap::from([("USDT".into(), dec!(20_000))]),
                perp_collateral_usd: dec!(20_000),
                perp_wallet_balance_usd: Some(dec!(20_000)),
                perp_equity_usd: Some(dec!(20_000)),
                perp_positions: BTreeMap::new(),
                perp_entry_prices: BTreeMap::new(),
                perp_used_margins_usd: BTreeMap::new(),
                synced_order_filled_qty: BTreeMap::from([(
                    "cid:r5okxreduceclose1".into(),
                    dec!(1.0),
                )]),
                synced_at_ms: crash_ts + 1_000,
            },
            // (b) Bybit 现货卖单已入快照（BTC=0，USDT=$95,000，`oid:bb-oid-sell-1` 已记 1.0）
            arb_types::HydratedAccountBalance {
                account_id: "bb-spot-sell-sub".into(),
                exchange: ExchangeId::Bybit,
                spot_balances: BTreeMap::from([("USDT".into(), dec!(95_000))]),
                perp_collateral_usd: dec!(95_000),
                perp_wallet_balance_usd: Some(dec!(95_000)),
                perp_equity_usd: Some(dec!(95_000)),
                perp_positions: BTreeMap::new(),
                perp_entry_prices: BTreeMap::new(),
                perp_used_margins_usd: BTreeMap::new(),
                synced_order_filled_qty: BTreeMap::from([("oid:bb-oid-sell-1".into(), dec!(1.0))]),
                synced_at_ms: crash_ts + 1_000,
            },
            // (c) Binance 网格账户：已有 +2.0 BTC 底仓（含本单已入快照的 0.2 BTC），本单在快照时刻 `snap_filled = 0.2`
            arb_types::HydratedAccountBalance {
                account_id: "bn-grid-sub".into(),
                exchange: ExchangeId::Binance,
                spot_balances: BTreeMap::new(),
                perp_collateral_usd: dec!(20_000),
                perp_wallet_balance_usd: Some(dec!(39_000)),
                perp_equity_usd: Some(dec!(39_000)),
                perp_positions: BTreeMap::from([("BTC/USDT".into(), dec!(2.0))]),
                perp_entry_prices: BTreeMap::from([("BTC/USDT".into(), dec!(95_000))]),
                perp_used_margins_usd: BTreeMap::from([("BTC/USDT".into(), dec!(19_000))]),
                synced_order_filled_qty: BTreeMap::from([(
                    "cid:r5-bn-grid-add-1".into(),
                    dec!(0.2),
                )]),
                synced_at_ms: crash_ts + 2_000,
            },
            // (d) Binance 未命中订单表账户：快照于 `crash_ts + 2_000` 已包含崩溃前 `pre_cancel = 0.2 ETH`（`venue_updated_at_ms = crash_ts + 100`）
            arb_types::HydratedAccountBalance {
                account_id: "bn-split-sub".into(),
                exchange: ExchangeId::Binance,
                spot_balances: BTreeMap::new(),
                perp_collateral_usd: dec!(9_880),
                perp_wallet_balance_usd: Some(dec!(10_000)),
                perp_equity_usd: Some(dec!(10_000)),
                perp_positions: BTreeMap::from([("ETH/USDT".into(), dec!(0.2))]),
                perp_entry_prices: BTreeMap::from([("ETH/USDT".into(), dec!(3_000))]),
                perp_used_margins_usd: BTreeMap::from([("ETH/USDT".into(), dec!(120))]),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: crash_ts + 2_000,
            },
        ],
        ..Default::default()
    };
    let sync_pkt = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-r5-test".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: crash_ts + 60_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        assigned_leases: Vec::new(),
        pending_sim_scenarios: Vec::new(),
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        runtime_config: Some(rt_sync),
        control_commands: Vec::new(),
    };
    assert!(
        arb_worker::agent::apply_authenticated_full_sync(
            &agent_cfg,
            &node2,
            sync_pkt,
            arb_worker::agent::SyncedControlMetadata::default(),
        )
        .await
    );

    // 断言 1（OKX & Bybit UTA 单池 1:1 守恒）：无独立 `subaccount_perp_collateral` 双桶克隆，现货与合约共享唯一 $10,500 自由现金桶！
    for (uta_acc, uta_ex) in [
        ("okx-uta-e2e", ExchangeId::Okx),
        ("bybit-uta-e2e", ExchangeId::Bybit),
    ] {
        assert_eq!(
            node2.portfolio.perp_collateral_for_account(uta_acc, uta_ex),
            None,
            "UTA account {uta_acc} MUST NOT register isolated subaccount_perp_collateral dual bucket"
        );
        assert_eq!(
            node2
                .portfolio
                .available_spot_balance_for_account(uta_acc, uta_ex, "USDT"),
            dec!(10_500)
        );
        assert_eq!(
            node2
                .portfolio
                .available_perp_collateral_for_account(uta_acc, uta_ex, "USDT"),
            dec!(10_500)
        );
        // 平仓释放 $9,500 `used_margin_usd` 后精确回到总现金 $20,000（绝不变为 $29,500 或 $39,000）！
        node2.portfolio.apply_account_fill_with_leverage(
            Some(uta_acc),
            uta_ex,
            "BTC/USDT",
            InstrumentType::Perp,
            Side::Sell,
            dec!(1.0),
            dec!(95_000),
            Decimal::ZERO,
            Decimal::ZERO,
            dec!(10),
        );
        assert_eq!(
            node2
                .portfolio
                .spot_balance_for_account(uta_acc, uta_ex, "USDT"),
            dec!(20_000),
            "Closing {uta_acc} 1.0 BTC perp position must restore exact $20,000 unified USDT cash"
        );
    }

    // 断言 2a：ReduceOnly 平仓卖单命中 `cid:r5okxreduceclose1 -> 1.0` -> 零反向幽灵空头（保持 0.0 BTC）！
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("okx-exit-sub", ExchangeId::Okx, "BTC/USDT"),
        Decimal::ZERO,
        "ReduceOnly close order already in synced_order_filled_qty MUST NOT create -1.0 BTC reverse phantom short!"
    );

    // 断言 2b：现货卖单命中 `oid:bb-oid-sell-1 -> 1.0` -> 零双倍记现金（保持 $95,000 USDT）！
    assert_eq!(
        node2
            .portfolio
            .spot_balance_for_account("bb-spot-sell-sub", ExchangeId::Bybit, "USDT"),
        dec!(95_000),
        "Spot Sell order already in synced_order_filled_qty MUST NOT double-credit +$95,000 to $190,000!"
    );

    // 断言 2c：网格底仓 +2.0 BTC + 新挂单增量 (0.5 - 0.2 = +0.3 BTC) -> 精确 +2.3 BTC（绝不被底仓吞没）！
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("bn-grid-sub", ExchangeId::Binance, "BTC/USDT"),
        dec!(2.3),
        "Existing +2.0 BTC position MUST NOT swallow +0.3 BTC post-snapshot delta on new grid order!"
    );

    // 断言 2d：未命中订单表的驻留单拆分 `pre_cancel=0.2`（已入快照）+ `boot_delta=0.3`（撤单新增）-> 精确 +0.5 ETH！
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("bn-split-sub", ExchangeId::Binance, "ETH/USDT"),
        dec!(0.5),
        "Unmatched resting order must skip pre_cancel(0.2) < last_sync_ts and backfill exact boot_delta(0.3) -> 0.5 ETH!"
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

/// Round 6 Worker 综合对抗回归（Groups 1.1, 1.3, 2.2, 3.4）：
/// 1. `Astralx` 与 `Hotcoin` 严格走物理隔离合约钱包（绝不从现货 USDT 扣减永续 `used_margin_usd`，绝不清空独立合约保证金桶）；
/// 2. `Bybit` UTA 组合保证金优先从对应结算计价币（`BTC/USDC` -> `"USDC"`）扣减仓位保证金，溢出部分再结合 `implied_total_used_margin` 从次要稳定币 `"USDT"` 扣减；
/// 3. `Crash-WAL` 启动恢复：支持 Hotcoin 去连字符 `cid:` 匹配去重；且当 `!settled_during_boot_cancel` 且 `venue_updated_at_ms` 为 `None` 时，按崩溃前 `wal_record_updated_at_ms` 作为因果上限，严防 `boot_probe_at_ms > synced_at_ms` 造成已入快照成交双倍记账；
/// 4. `ambiguous_escrow`：非 `PostOnly` 订单在 `filled_qty > 0 && avg_fill_price <= 0` 时保持冻结，直至下一轮查单拿到真实成交均价才解冻结算！
#[tokio::test]
async fn round6_worker_isolated_wallets_per_quote_margin_wal_causal_ts_and_zero_px_escrow() {
    use arb_venues::execution::ExchangeExecutor;
    use arb_worker::agent::WorkerAgentConfig;
    use arb_worker::node::WorkerExecutionNode;

    let tmp_dir = std::env::temp_dir().join(format!("arb_r6_worker_{}", Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let wal_path = tmp_dir.join("worker_r6_boot.redb");
    let crash_ts: i64 = 1_780_800_000_000;

    // 崩溃前写入两条 WAL：
    // (1) Hotcoin 带连字符 client_order_id `r6-hc-perp-01`（服务端快照存去连字符 `cid:r6hcperp01 -> 1.0`）
    // (2) Bybit 已经终态成交但驱动未返回 `venue_updated_at_ms`（`None`）且未命中订单表的 `r6-bb-no-ts-1`（`wal_record_updated_at_ms = crash_ts` < `synced_at_ms = crash_ts + 2_000`）
    {
        let cfg1 = SystemConfig {
            execution_mode: ExecutionMode::Live,
            ..Default::default()
        };
        let node1 = WorkerExecutionNode::try_new_with_wal_path(
            arb_config::ConfigManager::new_in_memory(cfg1),
            Some(&wal_path),
        )
        .unwrap();
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-hc-wal".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::PerpSpatialTaker,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "perp_spatial:ETH/USDT:hotcoin".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::from([(ExchangeId::Hotcoin, "hc-iso-sub".into())]),
                legs: vec![OrderRequest {
                    client_order_id: "r6-hc-perp-01".into(),
                    exchange: ExchangeId::Hotcoin,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(1.0),
                    limit_price: Some(dec!(3_000)),
                    decision_expected_price: Some(dec!(3_000)),
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: dec!(5),
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();
        node1
            .exec_wal
            .record_intent_before_dispatch_async(&arb_oms::wal::InFlightDualLegWalRecord {
                intent_id: Uuid::new_v4(),
                instance_id: Some("inst-bb-wal".into()),
                strategy: StrategyKind::Spatial,
                algorithm: AlgorithmId::PerpSpatialTaker,
                exit_plan: None,
                is_exit_intent: false,
                target_position_id: None,
                route_key: "perp_spatial:BTC/USDC:bybit".into(),
                expected_legs_count: 1,
                scoped_accounts: BTreeMap::from([(ExchangeId::Bybit, "bybit-pm-quote".into())]),
                legs: vec![OrderRequest {
                    client_order_id: "r6-bb-no-ts-1".into(),
                    exchange: ExchangeId::Bybit,
                    symbol: "BTC/USDC".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    order_type: OrderType::IocLimit,
                    quantity: dec!(0.5),
                    limit_price: Some(dec!(96_000)),
                    decision_expected_price: Some(dec!(96_000)),
                    is_rollback: false,
                    reduce_only: false,
                    effective_leverage: dec!(10),
                }],
                rollback_legs: Vec::new(),
                dispatched_at_ms: crash_ts,
                updated_at_ms: crash_ts,
                phase: arb_oms::wal::WalIntentPhase::DispatchedInFlight,
                recovery_note: None,
            })
            .await
            .unwrap();
    }

    struct R6MockExec {
        crash_ts: i64,
        escrow_probes: AtomicUsize,
    }
    #[async_trait]
    impl ExchangeExecutor for R6MockExec {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            LegExecutionResult {
                leg_index,
                client_order_id: req.client_order_id,
                account_id: Some("ax-iso-sub".into()),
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
                quote_to_usd_fx: Some(Decimal::ONE),
                success: false,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::AmbiguousTimeout,
                exchange_order_id: Some("ax-ambig-oid-1".into()),
                error: Some("socket read timeout".into()),
                latency_us: 100,
                execution_microstructure: None,
            }
        }
        async fn probe_order_progress(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            match req.client_order_id.as_str() {
                "r6-hc-perp-01" => Some(MakerOrderProgress {
                    exchange_order_id: "hc-oid-99".into(),
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(3_000),
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 5_000),
                }),
                "r6-bb-no-ts-1" => Some(MakerOrderProgress {
                    exchange_order_id: "bb-unindexed-oid".into(),
                    filled_qty: dec!(0.5),
                    avg_fill_price: dec!(96_000),
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    // 模拟交易所查单未带 `updatedTime`：必须回退到崩溃前 `wal_record_updated_at_ms = crash_ts` 而非当前墙钟！
                    venue_updated_at_ms: None,
                }),
                _ => None,
            }
        }
        async fn reconcile_ambiguous_order(
            &self,
            req: &OrderRequest,
            _sent_at_ms: i64,
        ) -> Option<MakerOrderProgress> {
            assert_eq!(req.client_order_id, "r6-ax-ambig-ioc-1");
            let step = self.escrow_probes.fetch_add(1, Ordering::SeqCst);
            if step < 5 {
                // 前 4 次协调器快速探针 (0..=3) + 第 1 次 ambiguous_escrow 后台探针 (4)：
                // 返回 `filled_qty = 1.0` 但 `avg_fill_price = 0` -> 非 PostOnly 严禁拿 collar limit_price 提前结清，必须继续托管！
                Some(MakerOrderProgress {
                    exchange_order_id: "ax-ambig-oid-1".into(),
                    filled_qty: dec!(1.0),
                    avg_fill_price: Decimal::ZERO,
                    is_terminal: true,
                    reported_fee: None,
                    reported_fee_asset: None,
                    trade_ids: Vec::new(),
                    venue_updated_at_ms: Some(self.crash_ts + 3_000),
                })
            } else {
                // 第 2 次 ambiguous_escrow 后台探针 (5)：真实成交均价 $3,050 到位 -> 允许解冻结清！
                Some(MakerOrderProgress {
                    exchange_order_id: "ax-ambig-oid-1".into(),
                    filled_qty: dec!(1.0),
                    avg_fill_price: dec!(3_050),
                    is_terminal: true,
                    reported_fee: Some(dec!(1.50)),
                    reported_fee_asset: Some("USDT".into()),
                    trade_ids: vec!["ax-t-1".into()],
                    venue_updated_at_ms: Some(self.crash_ts + 3_100),
                })
            }
        }
    }

    let mut cfg2 = SystemConfig {
        execution_mode: ExecutionMode::Live,
        ..Default::default()
    };
    cfg2.exchanges.astralx.enabled = true;
    let node2 = WorkerExecutionNode::try_new_with_wal_path(
        arb_config::ConfigManager::new_in_memory(cfg2),
        Some(&wal_path),
    )
    .unwrap();
    node2.install_custom_executor(Arc::new(R6MockExec {
        crash_ts,
        escrow_probes: AtomicUsize::new(0),
    }));

    let agent_cfg = WorkerAgentConfig {
        node_id: "worker-r6-test".into(),
        hostname: "localhost".into(),
        region: "ap-southeast-1".into(),
        zone: "ap-southeast-1a".into(),
        control_url: "http://127.0.0.1:9".into(),
        cluster_secret: "r6-test-cluster-secret-key-0123456789".into(),
        listen_addr: "127.0.0.1:9091".into(),
        worker_shards: 4,
        tags: Vec::new(),
    };
    let now_live_ms = Utc::now().timestamp_millis();
    node2.store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Astralx,
        symbol: "ETH/USDT".into(),
        instrument: InstrumentType::Perp,
        bids: vec![PriceLevel {
            price: dec!(3_049),
            quantity: dec!(50),
        }],
        asks: vec![PriceLevel {
            price: dec!(3_050),
            quantity: dec!(50),
        }],
        sequence: 1,
        timestamp_ms: now_live_ms,
        source: FeedSource::Simulated,
    });
    node2.catalog.upsert_spec(InstrumentSpec {
        exchange: ExchangeId::Astralx,
        symbol: "ETH/USDT".into(),
        instrument: InstrumentType::Perp,
        base_asset: "ETH".into(),
        quote_asset: "USDT".into(),
        price_tick: dec!(0.1),
        qty_step: dec!(0.01),
        min_qty: dec!(0.01),
        min_notional_usd: dec!(5),
        contract_multiplier: Decimal::ONE,
        funding_interval_hours: 8,
        deposit_enabled: true,
        withdraw_enabled: true,
        quote_deposit_enabled: true,
        quote_withdraw_enabled: true,
    });

    let rt_sync = WorkerRuntimeConfigSync {
        execution_mode: "live".into(),
        feed_mode: "live".into(),
        hydrated_accounts: vec![
            // AstralX 物理隔离钱包：现货 $8,000 USDT，合约已实现现金 $5,000、可用保证金 $4,400（已扣 $600 保证金）
            HydratedAccountBalance {
                account_id: "ax-iso-sub".into(),
                exchange: ExchangeId::Astralx,
                spot_balances: BTreeMap::from([("USDT".into(), dec!(8_000))]),
                perp_collateral_usd: dec!(4_400),
                perp_wallet_balance_usd: Some(dec!(5_000)),
                perp_equity_usd: Some(dec!(5_000)),
                perp_positions: BTreeMap::from([("ETH/USDT".into(), dec!(1.0))]),
                perp_entry_prices: BTreeMap::from([("ETH/USDT".into(), dec!(3_000))]),
                perp_used_margins_usd: BTreeMap::from([("ETH/USDT".into(), dec!(600))]),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: crash_ts + 2_000,
            },
            // Hotcoin 物理隔离钱包 + 去连字符 `cid:r6hcperp01 -> 1.0` 已入快照
            HydratedAccountBalance {
                account_id: "hc-iso-sub".into(),
                exchange: ExchangeId::Hotcoin,
                spot_balances: BTreeMap::from([("USDT".into(), dec!(6_000))]),
                perp_collateral_usd: dec!(3_400),
                perp_wallet_balance_usd: Some(dec!(4_000)),
                perp_equity_usd: Some(dec!(4_000)),
                perp_positions: BTreeMap::from([("ETH/USDT".into(), dec!(1.0))]),
                perp_entry_prices: BTreeMap::from([("ETH/USDT".into(), dec!(3_000))]),
                perp_used_margins_usd: BTreeMap::from([("ETH/USDT".into(), dec!(600))]),
                synced_order_filled_qty: BTreeMap::from([("cid:r6hcperp01".into(), dec!(1.0))]),
                synced_at_ms: crash_ts + 2_000,
            },
            // Bybit UTA 组合保证金：USDC $3,000 + USDT $7,000 = 总现金 $10,000；
            // `BTC/USDC` 仓位 `used_margin_usd = $3,500`，且 `perp_wallet_balance_usd ($10,000) - perp_collateral_usd ($5,500)` 隐含总占用 `$4,500`！
            // 必须优先扣完 $3,000 USDC -> 剩余 $1,500 溢出扣 USDT ($7,000 - $1,500 = $5,500)！
            // 同时包含已入快照（`synced_at_ms = crash_ts + 2_000 > wal_record_updated_at_ms = crash_ts`）的 `0.5 BTC/USDC` 持仓！
            HydratedAccountBalance {
                account_id: "bybit-pm-quote".into(),
                exchange: ExchangeId::Bybit,
                spot_balances: BTreeMap::from([
                    ("USDC".into(), dec!(3_000)),
                    ("USDT".into(), dec!(7_000)),
                ]),
                perp_collateral_usd: dec!(5_500),
                perp_wallet_balance_usd: Some(dec!(10_000)),
                perp_equity_usd: Some(dec!(10_000)),
                perp_positions: BTreeMap::from([("BTC/USDC".into(), dec!(0.5))]),
                perp_entry_prices: BTreeMap::from([("BTC/USDC".into(), dec!(96_000))]),
                perp_used_margins_usd: BTreeMap::from([("BTC/USDC".into(), dec!(3_500))]),
                synced_order_filled_qty: BTreeMap::new(),
                synced_at_ms: crash_ts + 2_000,
            },
        ],
        account_credentials: BTreeMap::from([(
            "ax-iso-sub".into(),
            LeasedAccountCredentials {
                account_id: "ax-iso-sub".into(),
                exchange: ExchangeId::Astralx,
                is_testnet: false,
                api_key: "ax-k".into(),
                api_secret: "ax-s".into(),
                passphrase: String::new(),
                clock_offset_ms: 0,
                privilege_scope: arb_types::KeyPrivilegeScope::TradingOnlyAgent,
            },
        )]),
        verified_perps: vec![(
            "inst-ax-escrow".into(),
            ExchangeId::Astralx,
            "ETH/USDT".into(),
        )],
        verified_perp_accounts: vec![(
            "inst-ax-escrow".into(),
            ExchangeId::Astralx,
            "ETH/USDT".into(),
            "ax-iso-sub".into(),
        )],
        ..Default::default()
    };
    let lease_ax = StrategyAssignmentLease {
        instance_id: "inst-ax-escrow".into(),
        strategy_name: "AstralX Escrow Test".into(),
        archetype_key: "quant_vol_breakout".into(),
        stage_key: "canary_live".into(),
        assigned_node_id: Some("worker-r6-test".into()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Astralx,
        lease_epoch: 1,
        lease_expires_at_ms: now_live_ms + 60_000,
        lease_ttl_remaining_ms: 30_000,
        symbols: vec!["ETH/USDT".into()],
        account_ids: vec!["ax-iso-sub".into()],
        allowed_exchanges: vec![ExchangeId::Astralx],
        symbol_routing_rules: Vec::new(),
        primary_exchange: Some(ExchangeId::Astralx),
        target_exchanges: vec![ExchangeId::Astralx],
        depth_tier_key: "l2_top5".into(),
        min_net_spread_bps: dec!(-50),
        order_notional_usd: dec!(3_050),
        allocated_capital_usd: dec!(10_000),
        enabled: true,
        max_loss_usd: dec!(500),
        remaining_loss_budget_usd: Some(dec!(500)),
        target_leverage: dec!(5),
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: BTreeMap::from([(
            "astralx:ETH/USDT".into(),
            "ax-iso-sub".into(),
        )]),
    };
    let sync_pkt = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-r6-test".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: now_live_ms + 60_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        assigned_leases: vec![lease_ax],
        pending_sim_scenarios: Vec::new(),
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(10_000),
            allocated_exposure_quota_usd: dec!(50_000),
            allocated_drawdown_budget_usd: dec!(5_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        runtime_config: Some(rt_sync),
        control_commands: Vec::new(),
    };
    assert!(
        arb_worker::agent::apply_authenticated_full_sync(
            &agent_cfg,
            &node2,
            sync_pkt,
            arb_worker::agent::SyncedControlMetadata::default(),
        )
        .await
    );

    // 1. AstralX & Hotcoin 物理隔离钱包：现货 USDT 毫发无损（$8,000 / $6,000），独立合约保证金桶精确保留（$4,400 / $3,400）！
    assert_eq!(
        node2
            .portfolio
            .available_spot_balance_for_account("ax-iso-sub", ExchangeId::Astralx, "USDT"),
        dec!(8_000)
    );
    assert_eq!(
        node2
            .portfolio
            .perp_collateral_for_account("ax-iso-sub", ExchangeId::Astralx),
        Some(dec!(4_400))
    );
    assert_eq!(
        node2
            .portfolio
            .available_spot_balance_for_account("hc-iso-sub", ExchangeId::Hotcoin, "USDT"),
        dec!(6_000)
    );
    assert_eq!(
        node2
            .portfolio
            .perp_collateral_for_account("hc-iso-sub", ExchangeId::Hotcoin),
        Some(dec!(3_400))
    );

    // 2. Hotcoin 去连字符 `cid:r6hcperp01` 命中订单表 -> 零双倍回放（保持 1.0 ETH，绝不变为 2.0 ETH）！
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("hc-iso-sub", ExchangeId::Hotcoin, "ETH/USDT"),
        dec!(1.0)
    );

    // 3. Bybit UTA 按结算计价币扣减（$3,000 USDC 扣至 0，$7,000 USDT 扣剩余 $1,500 -> $5,500 USDT），
    //    且 `venue_updated_at_ms == None` 时使用 `wal_record_updated_at_ms = crash_ts < synced_at_ms` -> 零双倍回放（保持 0.5 BTC/USDC）！
    assert_eq!(
        node2
            .portfolio
            .available_spot_balance_for_account("bybit-pm-quote", ExchangeId::Bybit, "USDC"),
        Decimal::ZERO
    );
    assert_eq!(
        node2
            .portfolio
            .available_spot_balance_for_account("bybit-pm-quote", ExchangeId::Bybit, "USDT"),
        dec!(5_500)
    );
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("bybit-pm-quote", ExchangeId::Bybit, "BTC/USDC"),
        dec!(0.5),
        "Pre-crash WAL fill with venue_updated_at_ms=None MUST use wal_record_updated_at_ms and NEVER double-apply over synced snapshot!"
    );

    // 4. `ambiguous_escrow` 零均价保护：下发一笔 T0 验证豁免的 `ReduceOnlyExit` 在 AstralX 返回 `AmbiguousTimeout`
    let ambig_opp = ArbitrageOpportunity {
        schema_version: arb_types::CURRENT_SCHEMA_VERSION,
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        algorithm: AlgorithmId::QuantVolBreakout,
        route_key: "quant_vol_breakout:ETH/USDT:astralx:close".into(),
        summary: "astralx ambig close".into(),
        raw_spread_bps: dec!(10),
        estimated_cost_bps: dec!(2),
        factor_score_bps: dec!(8),
        edge_estimate: None,
        notional_usd: dec!(3_049),
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: ExchangeId::Astralx,
            symbol: "ETH/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Sell,
            expected_price: dec!(3_049),
            quantity: dec!(1.0),
            client_order_id: Some("r6-ax-ambig-ioc-1".into()),
            reduce_only: true,
        }],
        detected_at_ms: now_live_ms,
        intent_kind: OpportunityIntentKind::ReduceOnlyExit,
        exit_plan: None,
        cost_breakdown: None,
        cost_estimate: None,
    };
    assert!(node2.dispatch_opportunity_and_wait(ambig_opp).await);
    assert_eq!(node2.escrowed_ambiguous_plans_count(), 1);

    // 第 1 轮 `reconcile_escrowed_ambiguous_orders_once`：查单返回 `filled_qty = 1.0, avg_fill_price = 0` -> 非 PostOnly 必须继续托管！
    let _ = node2.reconcile_escrowed_ambiguous_orders_once().await;
    assert_eq!(
        node2.escrowed_ambiguous_plans_count(),
        1,
        "Non-PostOnly ambiguous order with filled_qty > 0 and avg_fill_price == 0 MUST remain escrowed!"
    );

    // 第 2 轮 `reconcile_escrowed_ambiguous_orders_once`：查单返回真实成交均价 `3050` -> 精确平仓归零并释放托管！
    let _ = node2.reconcile_escrowed_ambiguous_orders_once().await;
    assert_eq!(node2.escrowed_ambiguous_plans_count(), 0);
    assert_eq!(
        node2
            .portfolio
            .perp_position_for_account("ax-iso-sub", ExchangeId::Astralx, "ETH/USDT"),
        Decimal::ZERO
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn live_mode_throttles_shadow_paper_per_symbol_while_keeping_canary_realtime_and_quant_cold_budget()
{
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.execution_mode = ExecutionMode::Live;
    cfg.symbols = vec!["ETH/USDT".into(), "SOL/USDT".into()];
    let node = WorkerExecutionNode::from_system_config(cfg);
    let now_ms = Utc::now().timestamp_millis();

    let mk_lease = |id: &str, stage: &str| StrategyAssignmentLease {
        instance_id: id.into(),
        strategy_name: id.into(),
        archetype_key: "spatial_taker_taker".into(),
        stage_key: stage.into(),
        assigned_node_id: Some("worker-tyo-test".into()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now_ms + 30_000,
        lease_ttl_remaining_ms: 30_000,
        symbols: vec!["ETH/USDT".into(), "SOL/USDT".into()],
        account_ids: Vec::new(),
        allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Okx],
        symbol_routing_rules: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        depth_tier_key: "bbo".into(),
        min_net_spread_bps: dec!(10.0),
        order_notional_usd: dec!(100.0),
        allocated_capital_usd: dec!(1_000.0),
        enabled: true,
        max_loss_usd: Decimal::ZERO,
        remaining_loss_budget_usd: None,
        target_leverage: Decimal::ONE,
        pause_new_orders: false,
        approved_model_hash: None,
        approved_cost_model_version: None,
        kline_live_seal: None,
        claimed_accounts: BTreeMap::new(),
    };

    let sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-tyo-test".into(),
        status: WorkerNodeStatus::Online,
        config_version: 1,
        node_lease_epoch: 1,
        lease_expires_at_ms: now_ms + 30_000,
        lease_ttl_remaining_ms: 30_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(5_000),
            allocated_exposure_quota_usd: dec!(10_000),
            allocated_drawdown_budget_usd: dec!(1_000),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![
            mk_lease("canary-spatial-rt", "canary_live"),
            mk_lease("shadow-spatial-1hz", "shadow_paper"),
        ],
        pending_sim_scenarios: Vec::new(),
        control_commands: Vec::new(),
        runtime_config: None,
    };
    apply_control_plane_sync(&node, &sync);

    // 1. ETH/USDT 连续两次紧邻脏批次：canary_live 必须两次实时评估，shadow_paper 仅评估 1 次
    node.evaluate_dirty_batch(&["ETH/USDT".into()]).await;
    node.evaluate_dirty_batch(&["ETH/USDT".into()]).await;

    let snaps_after_eth = node.cluster.sandbox.snapshots();
    let canary_eth = snaps_after_eth
        .iter()
        .find(|s| s.strategy_id == "canary-spatial-rt")
        .unwrap();
    let shadow_eth = snaps_after_eth
        .iter()
        .find(|s| s.strategy_id == "shadow-spatial-1hz")
        .unwrap();
    assert_eq!(canary_eth.evaluations_total, 2);
    assert_eq!(shadow_eth.evaluations_total, 1);

    // 2. 紧接着触发 SOL/USDT：按符号独立节流，shadow_paper 不受 ETH 冷却影响而立即评估第 2 次
    node.evaluate_dirty_batch(&["SOL/USDT".into()]).await;
    let snaps_after_sol = node.cluster.sandbox.snapshots();
    let shadow_sol = snaps_after_sol
        .iter()
        .find(|s| s.strategy_id == "shadow-spatial-1hz")
        .unwrap();
    assert_eq!(shadow_sol.evaluations_total, 2);

    // 3. 冷平面量化沙箱必须使用 250ms 独立 SLA 预算且无误报
    let quant_sb = snaps_after_sol
        .iter()
        .find(|s| s.strategy_id == "core-quant-alpha")
        .expect("core-quant-alpha sandbox must be registered");
    assert_eq!(quant_sb.sla_budget_us, 250_000);
    assert_eq!(quant_sb.sla_breaches_total, 0);
}
