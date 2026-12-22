use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;
use tracing_subscriber::EnvFilter;

use arb_control_plane::engine::ArbitrageEngine;
use arb_control_plane::market::{spawn_market_feeds, MarketFeedContext};
use arb_control_plane::persistence::ConfigManager;
use arb_control_plane::types::NodeRole;
use arb_control_plane::web::build_router;

#[derive(Debug, Parser)]
#[command(
    name = "arb-control-plane",
    version,
    about = "ArbitrageOS Standalone Enterprise Control-Plane & Worker Fleet Coordinator API (:8080)"
)]
struct CliArgs {
    /// Listen host address
    #[arg(long, default_value = "0.0.0.0")]
    host: String,

    /// Admin-API port (RBAC Governance, Encrypted Vault, Fleet Scheduler & Internal Cluster RPC)
    #[arg(long, default_value_t = 8080)]
    port: u16,

    /// Advertised Desk-API URL for cluster metadata
    #[arg(
        long,
        alias = "desk-api-origin",
        default_value = "http://127.0.0.1:8081"
    )]
    desk_api_url: String,

    /// Optional path to base TOML config
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// Data directory for SQLite WAL database & runtime config persistence
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// Disable reference market feed on Control-Plane
    #[arg(long, default_value_t = false)]
    no_reference_feed: bool,

    /// One-shot cleanup of persisted demo accounts, demo strategies/rules, and simulated execution history
    #[arg(long, default_value_t = false)]
    purge_demo_data: bool,

    /// Delegate 6-venue periodic REST balance/ledger/catalog polling to standalone `arb-reconciler` (:9092)
    #[arg(long, default_value_t = false)]
    external_reconciler: bool,

    /// One-shot idempotent rebuild of canonical round-trip ledger (`arb_v7_round_trips*`) from historical executions & funding events
    #[arg(long, default_value_t = false)]
    rebuild_round_trip_ledger: bool,

    /// Optional UTC millisecond lower bound for `--rebuild-round-trip-ledger`
    #[arg(long)]
    from: Option<i64>,

    /// One-shot promotion of credentialed local_paper accounts to Mainnet and live read-only key verification audit
    #[arg(long, default_value_t = false)]
    promote_and_verify_mainnet_accounts: bool,

    /// One-shot pruning of flat uncalibrated legacy CanaryLive/ProductionLive strategy instances
    #[arg(long, default_value_t = false)]
    prune_uncalibrated_live_instances: bool,

    /// One-shot recovery of the latest unmasked historical alert channel config and live test push
    #[arg(long, default_value_t = false)]
    restore_historical_alerts_and_test: bool,
}

/// 启动控制面异步网关，固定分配 6 个 Tokio 工作线程以保障 2 核云主机上高并发内部遥测与外部管理请求互不饥饿。
#[tokio::main(worker_threads = 6)]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,arb_control_plane=info,arb_control_plane=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();

    let args = CliArgs::parse();
    let (config_mgr, data_dir) = ConfigManager::load_with_runtime_persistence(
        args.config.as_deref(),
        args.data_dir.as_deref(),
    )?;
    config_mgr.update_with(false, |cfg| {
        cfg.server.host = args.host.clone();
        cfg.server.port = args.port;
        cfg.cluster.node_role = NodeRole::ControlPlane;
        Ok(())
    })?;

    let engine =
        ArbitrageEngine::try_new_with_persistence_async(config_mgr.clone(), Some(&data_dir))
            .await?;
    engine.observability.install_global_panic_hook();

    if args.rebuild_round_trip_ledger {
        let report = engine.rebuild_round_trip_ledger(args.from)?;
        engine.db.flush_pending_writes_async().await;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    if args.promote_and_verify_mainnet_accounts {
        let report = engine.promote_and_verify_mainnet_accounts().await;
        engine.db.flush_pending_writes_async().await;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    if args.prune_uncalibrated_live_instances {
        let report = engine.prune_uncalibrated_flat_live_instances();
        engine.db.flush_pending_writes_async().await;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    if args.restore_historical_alerts_and_test {
        let report = engine.restore_historical_alert_channels_and_test().await?;
        engine.db.flush_pending_writes_async().await;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    let keep_demo_users = std::env::var("ARB_SEED_DEMO_USERS")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if !keep_demo_users {
        let disabled_demo_users = engine.rbac.disable_unmodified_demo_subaccounts();
        if disabled_demo_users > 0 {
            info!(
                disabled_demo_users = disabled_demo_users,
                "Automatically disabled unmodified default-password demo sub-accounts (risk/trader/auditor)"
            );
        }
    }

    let is_live_mode = config_mgr.get().execution_mode == arb_control_plane::config::ExecutionMode::Live
        || arb_control_plane::config::is_live_execution_env();
    let strict_secrets = is_live_mode
        || std::env::var("ARB_STRICT_SECRETS")
            .ok()
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if strict_secrets {
        if !engine.account_registry.is_using_custom_master_key() {
            anyhow::bail!(
                "Security Gate (Live / ARB_STRICT_SECRETS): ARB_MASTER_KEY or strong ARB_CLUSTER_SECRET must be explicitly configured"
            );
        }
        engine.fleet.ensure_production_ready()?;
        engine.rbac.ensure_production_ready()?;
    } else {
        if !engine.account_registry.is_using_custom_master_key() {
            tracing::warn!(
                "Security Notice: ARB_MASTER_KEY is using the local dev fallback — set ARB_MASTER_KEY in production .env"
            );
        }
        if engine.fleet.is_using_default_cluster_secret() {
            tracing::warn!(
                "Security Notice: ARB_CLUSTER_SECRET is using the local dev fallback — set ARB_CLUSTER_SECRET in production .env"
            );
        }
        if engine.rbac.is_default_admin_password_active() {
            tracing::warn!(
                "Security Notice: SuperAdmin account 'admin' still uses the initial password — change it immediately in Admin Console!"
            );
        }
    }
    if args.purge_demo_data {
        let (acc_n, rule_n, inst_n) = engine.purge_demo_and_simulated_data()?;
        info!(
            removed_demo_accounts = acc_n,
            removed_demo_rules = rule_n,
            removed_demo_instances = inst_n,
            "Completed purging demo/simulated data from persistence store"
        );
        return Ok(());
    }
    // Control-Plane never places exchange orders itself — 100% of execution runs on registered `arb-worker` nodes!
    engine.set_paused(true);

    let admin_origin = format!("http://127.0.0.1:{}", args.port);
    engine
        .fleet
        .set_api_origins(admin_origin, args.desk_api_url);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let feed_handles = if !args.no_reference_feed {
        let rules_for_feed = engine.rule_engine.clone();
        let fleet_for_feed = engine.fleet.clone();
        spawn_market_feeds(
            MarketFeedContext {
                config_mgr: config_mgr.clone(),
                store: engine.store.clone(),
                sim_controller: engine.sim_controller.clone(),
                vault: Some(engine.credential_vault.clone()),
                catalog: Some(engine.catalog.clone()),
                extra_symbols_provider: Some(std::sync::Arc::new(move || {
                    rules_for_feed
                        .list_rules()
                        .into_iter()
                        .filter(|r| r.enabled)
                        .map(|r| r.symbol)
                        .collect()
                })),
                skip_exchange_ws_predicate: Some(std::sync::Arc::new(move |ex| {
                    fleet_for_feed.has_online_worker_for_exchange(ex)
                })),
            },
            &shutdown_rx,
        )
    } else {
        Vec::new()
    };

    let sys_cfg = engine.config_mgr.get();
    let wal_tel = engine.audit_store.start_async_wal_pipeline(
        sys_cfg.cluster.wal_queue_capacity,
        sys_cfg.cluster.wal_batch_size,
        sys_cfg.cluster.wal_flush_interval_ms,
    );
    engine.cluster.attach_wal_telemetry(wal_tel);
    engine.publish_rcu_snapshot();

    let leverage_handle = engine.fleet.spawn_leverage_checks(engine.clone(), shutdown_rx.clone())?;
    let kline_trial_handle = engine
        .kline_trials
        .spawn_binance_trial_supervisor(shutdown_rx.clone());
    let kline_screening_handle = engine
        .kline_trials
        .spawn_auto_screening_scheduler(shutdown_rx.clone());
    let watchdog_handle = engine
        .fleet
        .spawn_watchdog(engine.clone(), shutdown_rx.clone());

    let rcu_engine = engine.clone();
    let mut rcu_shutdown = shutdown_rx.clone();
    let rcu_handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(500));
        loop {
            tokio::select! {
                _ = rcu_shutdown.changed() => break,
                _ = ticker.tick() => {
                    rcu_engine.publish_rcu_snapshot_on_demand();
                }
            }
        }
    });

    let external_reconciler = args.external_reconciler
        || std::env::var("ARB_EXTERNAL_RECONCILER")
            .ok()
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));

    // 首次校时后和每轮定期校时后检查密钥；当启用独立 `arb-reconciler` 时跳过内嵌交易所账本轮询以物理隔离控制面租约心跳。
    let probe_engine = engine.clone();
    let mut probe_shutdown = shutdown_rx.clone();
    let probe_handle = tokio::spawn(async move {
        probe_engine.auto_detect_all_accounts().await;
        if external_reconciler {
            probe_engine.refresh_all_accounts_credential_access().await;
        } else {
            probe_engine.sync_calibrated_accounts().await;
            tokio::select! {
                _ = probe_shutdown.changed() => return,
                _ = tokio::time::sleep(Duration::from_millis(3500)) => {
                    probe_engine.auto_detect_all_accounts().await;
                    probe_engine.sync_live_exchange_balances().await;
                }
            }
        }
        const BALANCE_INTERVAL: Duration = Duration::from_secs(20);
        const CALIBRATION_TICKS: u64 = 6;
        let mut balance_ticker = tokio::time::interval(BALANCE_INTERVAL);
        balance_ticker.tick().await;
        let mut tick_idx = 0u64;
        loop {
            tokio::select! {
                _ = probe_shutdown.changed() => break,
                _ = balance_ticker.tick() => {
                    tick_idx += 1;
                    if tick_idx.is_multiple_of(1080) {
                        let _ = probe_engine.db.maintain_opportunity_retention_async().await;
                    }
                    if external_reconciler {
                        if tick_idx.is_multiple_of(CALIBRATION_TICKS) {
                            probe_engine.auto_detect_all_accounts().await;
                            probe_engine.refresh_all_accounts_credential_access().await;
                        }
                    } else if tick_idx.is_multiple_of(CALIBRATION_TICKS) {
                        probe_engine.sync_calibrated_accounts().await;
                    } else {
                        probe_engine.sync_live_exchange_balances().await;
                    }
                }
            }
        }
    });

    // 后台 30 秒运行期全链路健康巡检看门狗：持续监控各所行情新鲜度、鉴权状态、工作节点存活与数据库连接，自动输出日志并发射去重告警
    let diag_engine = engine.clone();
    let mut diag_shutdown = shutdown_rx.clone();
    let diag_handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(30));
        ticker.tick().await;
        let mut seq = 0u64;
        loop {
            tokio::select! {
                _ = diag_shutdown.changed() => break,
                _ = ticker.tick() => {
                    seq += 1;
                    let de = diag_engine.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        de.run_health_watchdog_tick(seq);
                    })
                    .await;
                }
            }
        }
    });

    // 后台启动 4 秒后执行一次全量 5 大交易所币对与币种充提同步，随后每 1 小时自动定时同步并持久化
    let cat_engine = engine.clone();
    let mut cat_shutdown = shutdown_rx.clone();
    let cat_sync_handle = tokio::spawn(async move {
        tokio::select! {
            _ = cat_shutdown.changed() => return,
            _ = tokio::time::sleep(Duration::from_secs(4)) => {
                let statuses = cat_engine.sync_exchange_catalog(None).await;
                let ok_venues = statuses.iter().filter(|s| s.last_error.is_none()).count();
                info!(ok_venues = ok_venues, "启动期自动同步各交易所全量币对与币种目录完成");
            }
        }
        let mut hourly = tokio::time::interval(Duration::from_secs(3600));
        hourly.tick().await;
        loop {
            tokio::select! {
                _ = cat_shutdown.changed() => break,
                _ = hourly.tick() => {
                    let statuses = cat_engine.sync_exchange_catalog(None).await;
                    let ok_venues = statuses.iter().filter(|s| s.last_error.is_none()).count();
                    info!(ok_venues = ok_venues, "每小时定时同步各交易所全量币对与币种目录完成");
                }
            }
        }
    });

    let admin_addr: SocketAddr = format!("{}:{}", args.host, args.port).parse()?;
    let admin_listener = TcpListener::bind(admin_addr).await?;
    info!(
        "Standalone arb-control-plane listening on http://{} (Mandatory Bearer RBAC Auth enabled; Viewer accounts denied)",
        admin_addr
    );

    let shutdown_engine = engine.clone();
    let admin_app = build_router(engine);
    axum::serve(
        admin_listener,
        admin_app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
            #[cfg(unix)]
            {
                use tokio::signal::unix::{signal, SignalKind};
                if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => {}
                        _ = sigterm.recv() => {}
                    }
                } else {
                    let _ = tokio::signal::ctrl_c().await;
                }
            }
            #[cfg(not(unix))]
            {
                let _ = tokio::signal::ctrl_c().await;
            }
            let _ = shutdown_tx.send(true);
        })
        .await?;

    let _ = leverage_handle.await;
    let _ = kline_trial_handle.await;
    let _ = kline_screening_handle.await;
    let _ = watchdog_handle.await;
    let _ = rcu_handle.await;
    let _ = probe_handle.await;
    let _ = diag_handle.await;
    let _ = cat_sync_handle.await;
    for h in feed_handles {
        let _ = h.await;
    }
    shutdown_engine.audit_store.shutdown_and_flush_async().await;
    shutdown_engine.db.flush_pending_writes_async().await;
    Ok(())
}
