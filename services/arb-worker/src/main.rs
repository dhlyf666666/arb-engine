use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;
use tracing_subscriber::EnvFilter;

use arb_worker::agent::{spawn_worker_control_agent, WorkerAgentConfig};
use arb_worker::config::{ExecutionMode, FeedMode, SystemConfig};
use arb_worker::http_probe::{build_worker_probe_router, WorkerHttpState};
use arb_worker::market::rtt_prober::ExchangeRttProber;
use arb_worker::market::{spawn_governed_market_feeds, WorkerMarketFeedContext};
use arb_worker::node::WorkerExecutionNode;
use arb_worker::persistence::ConfigManager;
use arb_worker::subscription::{DepthTier, SubscriptionGovernor, SubscriptionGovernorConfig};
use arb_worker::types::{ExchangeId, NodeRole, VenueLatencyProbe};

#[derive(Debug, Parser)]
#[command(
    name = "arb-worker",
    version = "4.0.0",
    about = "ArbitrageOS v4.0 — Standalone Multi-Shard High-Frequency Execution Worker Node (Zero UI / Zero Control-Plane Code)"
)]
pub struct WorkerCli {
    #[arg(long)]
    pub node_id: String,

    #[arg(long, default_value = "ap-northeast-1")]
    pub region: String,

    #[arg(long, default_value = "tokyo-az1")]
    pub zone: String,

    #[arg(long, default_value = "http://127.0.0.1:8080")]
    pub control_url: String,

    #[arg(long, default_value = "127.0.0.1")]
    pub listen_host: String,

    #[arg(long, default_value_t = 9091)]
    pub listen_port: u16,

    #[arg(long, default_value_t = false)]
    pub allow_insecure_http: bool,

    #[arg(long, default_value_t = 4)]
    pub shards: usize,

    #[arg(long, default_value = "spot,perp,uta")]
    pub tags: String,

    #[arg(long, default_value_t = 2)]
    pub binance_rtt_ms: u64,

    #[arg(long, default_value_t = 5)]
    pub okx_rtt_ms: u64,

    #[arg(long, default_value_t = 4)]
    pub bybit_rtt_ms: u64,

    #[arg(long, default_value_t = 6)]
    pub astralx_rtt_ms: u64,

    #[arg(long, default_value_t = 8)]
    pub hotcoin_rtt_ms: u64,

    #[arg(long, default_value_t = 9)]
    pub hyperliquid_rtt_ms: u64,

    #[arg(long, default_value = "paper")]
    pub mode: String,

    #[arg(long, default_value = "live")]
    pub feed: String,

    #[arg(short, long)]
    pub config: Option<PathBuf>,

    /// Local redb Crash-Recovery Execution WAL path (auto-reconciles & flattens orphaned single-leg exposures on restart)
    #[arg(long)]
    pub wal_path: Option<PathBuf>,
}

/// 校验跨主机控制面通信地址：非本机回环地址必须使用加密 `https://` 传输，防止实盘密钥在网络层明文暴露。
fn validate_control_plane_transport(control_url: &str, allow_insecure: bool) -> Result<()> {
    let allow_env = env::var("ARB_ALLOW_INSECURE_CLUSTER_HTTP")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if allow_insecure || allow_env {
        return Ok(());
    }
    let parsed = url::Url::parse(control_url.trim())?;
    let host = parsed.host_str().unwrap_or_default().to_lowercase();
    let is_loopback = matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]");
    if !is_loopback && parsed.scheme() != "https" {
        anyhow::bail!(
            "Security Policy: non-loopback control_url '{}' must use https:// (pass --allow-insecure-http only inside isolated private VPCs)",
            control_url
        );
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    let args = WorkerCli::parse();
    validate_control_plane_transport(&args.control_url, args.allow_insecure_http)?;

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                EnvFilter::new("info,arb_worker=info,arb_worker=info")
            }),
        )
        .with_target(false)
        .compact()
        .init();

    let base_cfg = SystemConfig::load_worker(args.config.as_deref())?;
    let cfg_mgr = ConfigManager::new_in_memory(base_cfg);
    cfg_mgr.update_with(false, |cfg| {
        cfg.cluster.node_role = NodeRole::StrategyShard;
        cfg.cluster.worker_shards = args.shards.clamp(1, 32);
        cfg.execution_mode = if args.mode.eq_ignore_ascii_case("live") {
            ExecutionMode::Live
        } else {
            ExecutionMode::Paper
        };
        cfg.feed_mode = match args.feed.to_lowercase().as_str() {
            "simulated" | "sim" => FeedMode::Simulated,
            "live" => FeedMode::Live,
            _ => FeedMode::HybridAuto,
        };
        Ok(())
    })?;

    let effective_wal_path = args.wal_path.clone().or_else(|| {
        env::var("ARB_WORKER_WAL_PATH")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
    });
    let is_live_mode = cfg_mgr.get().execution_mode == ExecutionMode::Live;
    if is_live_mode && effective_wal_path.is_none() {
        anyhow::bail!(
            "Safety Gate: --wal-path (or ARB_WORKER_WAL_PATH) is mandatory when --mode live; in-memory Crash-WAL fallback is forbidden in production"
        );
    }
    let node = WorkerExecutionNode::try_new_with_wal_path(
        cfg_mgr.clone(),
        effective_wal_path.as_deref(),
    )?;
    node.observability.install_global_panic_hook();
    // 实盘模式下必须在向管控面完成首次注册并水合子账户密钥后、解封分片执行前对账恢复 Crash-WAL（见 `ensure_boot_wal_recovered_once`）
    if !is_live_mode {
        let recovered = node.recover_crash_wal_on_boot().await;
        if !recovered.is_empty() {
            info!(
                recovered_intents = recovered.len(),
                "Completed paper worker redb Crash-WAL startup reconciliation"
            );
        }
    }
    let cluster_secret = match env::var("ARB_CLUSTER_SECRET")
        .ok()
        .filter(|s| !s.trim().is_empty())
    {
        Some(secret) => {
            if is_live_mode
                && (secret.trim().len() < 16 || secret.trim() == "arb-cluster-hmac-v3-default")
            {
                anyhow::bail!(
                    "Security Gate: ARB_CLUSTER_SECRET must be >= 16 characters and non-default when --mode live"
                );
            }
            secret
        }
        None => {
            if is_live_mode {
                anyhow::bail!(
                    "Security Gate: ARB_CLUSTER_SECRET must be configured when --mode live"
                );
            }
            tracing::warn!(
                "ARB_CLUSTER_SECRET is not set — falling back to local development cluster secret. Configure ARB_CLUSTER_SECRET in production!"
            );
            "arb-cluster-hmac-v3-default".to_string()
        }
    };

    let hostname = env::var("HOSTNAME").unwrap_or_else(|_| args.node_id.clone());
    let listen_addr = format!("{}:{}", args.listen_host, args.listen_port);
    let tags: Vec<String> = args
        .tags
        .split(',')
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .collect();

    let rtt_prober = ExchangeRttProber::new(vec![
        VenueLatencyProbe {
            exchange: ExchangeId::Binance,
            rtt_ms: args.binance_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Okx,
            rtt_ms: args.okx_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Bybit,
            rtt_ms: args.bybit_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Astralx,
            rtt_ms: args.astralx_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Hotcoin,
            rtt_ms: args.hotcoin_rtt_ms,
        },
        VenueLatencyProbe {
            exchange: ExchangeId::Hyperliquid,
            rtt_ms: args.hyperliquid_rtt_ms,
        },
    ]);
    node.attach_rtt_prober(rtt_prober.clone());

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    info!(
        node_id = %args.node_id,
        region = %args.region,
        zone = %args.zone,
        shards = args.shards,
        control_url = %args.control_url,
        "Booting Standalone High-Frequency WorkerExecutionNode (26-module self-contained execution engine)"
    );

    if let Ok(n) = node.catalog.sync_live_exchange_specs().await {
        node.sync_catalog_funding_intervals_to_store();
        info!(
            synced_specs = n,
            "工作节点启动期预同步各交易所活跃币对目录与动态费率周期完成"
        );
    }

    let rtt_handle = rtt_prober.spawn_background_probe(shutdown_rx.clone());
    let worker_gov = SubscriptionGovernor::new(SubscriptionGovernorConfig {
        default_depth_tier: DepthTier::L2Top5,
        ..Default::default()
    });
    let feed_handles = spawn_governed_market_feeds(
        WorkerMarketFeedContext {
            config_mgr: cfg_mgr.clone(),
            store: node.store.clone(),
            sim_controller: node.sim_controller.clone(),
            vault: Some(node.credential_vault.clone()),
            catalog: Some(node.catalog.clone()),
            extra_symbols_provider: None,
            skip_exchange_ws_predicate: None,
        },
        Some(worker_gov),
        &shutdown_rx,
    );
    let cat_node = node.clone();
    let mut cat_sd = shutdown_rx.clone();
    let cat_handle = tokio::spawn(async move {
        let mut hourly = tokio::time::interval(Duration::from_secs(3600));
        hourly.tick().await;
        loop {
            tokio::select! {
                _ = cat_sd.changed() => break,
                _ = hourly.tick() => {
                    if cat_node.catalog.sync_live_exchange_specs().await.is_ok() {
                        cat_node.sync_catalog_funding_intervals_to_store();
                    }
                }
            }
        }
    });
    let runtime_handle = node.spawn_runtime_loop(shutdown_rx.clone());
    let warmup_handle = spawn_hourly_kline_warmup(node.clone(), shutdown_rx.clone());
    let kline_live_handle = arb_worker::kline_live::spawn_kline_live_runner(node.clone(), shutdown_rx.clone());
    let exec_daemon_handles = node.spawn_execution_daemons(shutdown_rx.clone());
    let agent_handle = spawn_worker_control_agent(
        WorkerAgentConfig {
            node_id: args.node_id.clone(),
            hostname,
            region: args.region.clone(),
            zone: args.zone,
            listen_addr,
            control_url: args.control_url,
            cluster_secret,
            worker_shards: args.shards.clamp(1, 32),
            tags,
        },
        node.clone(),
        rtt_prober,
        shutdown_rx,
    );

    let drain_node = node.clone();
    let app = build_worker_probe_router(WorkerHttpState {
        node_id: args.node_id.clone(),
        region: args.region,
        node,
    });

    let bind_addr: SocketAddr = format!("{}:{}", args.listen_host, args.listen_port).parse()?;
    let listener = TcpListener::bind(bind_addr).await?;
    info!(
        node_id = %args.node_id,
        "Headless worker health & Prometheus metrics exporter listening on http://{}",
        bind_addr
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            #[cfg(unix)]
            {
                use tokio::signal::unix::{signal, SignalKind};
                if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => {
                            info!("Received SIGINT (Ctrl-C) -> entering 3,000ms graceful execution drain");
                        }
                        _ = sigterm.recv() => {
                            info!("Received SIGTERM -> entering 3,000ms graceful execution drain");
                        }
                    }
                } else {
                    let _ = tokio::signal::ctrl_c().await;
                }
            }
            #[cfg(not(unix))]
            {
                let _ = tokio::signal::ctrl_c().await;
            }
            drain_node
                .graceful_shutdown_drain(Duration::from_millis(3_000))
                .await;
            let _ = shutdown_tx.send(true);
        })
        .await?;

    let _ = rtt_handle.await;
    let _ = agent_handle.await;
    let _ = runtime_handle.await;
    let _ = warmup_handle.await;
    let _ = kline_live_handle.await;
    let _ = cat_handle.await;
    for h in exec_daemon_handles {
        let _ = h.await;
    }
    for h in feed_handles {
        let _ = h.await;
    }
    Ok(())
}

/// 在独立冷平面后台任务中拉取 Binance UM-Perp 最近 200 根已闭合 `1h` 公开 K 线，
/// 为 `1h` 多日 BTC 趋势共振突破策略完成启动期特征水合（零热路径阻塞，零私有密钥依赖）。
fn spawn_hourly_kline_warmup(
    node: WorkerExecutionNode,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let Ok(client) = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
        else {
            return;
        };
        let mut last_hydrated: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut tick = tokio::time::interval(Duration::from_secs(10));
        let mut cycle: u64 = 0;
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = tick.tick() => {
                    cycle += 1;
                    // 每 10s 检测新加入租约的币对；每 30 分钟（180 轮）全量刷新一次已水合集合。
                    let mut targets: Vec<String> = node.config_mgr.get_arc().symbols.clone();
                    if !targets.iter().any(|s| s == "BTC/USDT") {
                        targets.push("BTC/USDT".to_string());
                    }
                    let need_full_refresh = cycle % 180 == 1;
                    let pending: Vec<String> = targets
                        .into_iter()
                        .filter(|s| s.ends_with("/USDT") && s != "USDC/USDT" && s != "FDUSD/USDT")
                        .filter(|s| need_full_refresh || !last_hydrated.contains(s))
                        .collect();
                    if pending.is_empty() {
                        continue;
                    }
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    let mut newly_ok = 0usize;
                    for sym in pending {
                        if let Some(bars) = fetch_binance_closed_1h_klines(&client, &sym, now_ms).await {
                            if !bars.is_empty() {
                                node.quant_engine.hydrate_external_hourly_bars(&bars);
                                last_hydrated.insert(sym);
                                newly_ok += 1;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(80)).await;
                    }
                    if newly_ok > 0 {
                        info!(
                            hydrated_symbols = newly_ok,
                            total_hydrated = last_hydrated.len(),
                            "冷平面 1h 公开历史 K 线水合完成（供 QuantMtfTrendTrailing 零等待评估）"
                        );
                    }
                }
            }
        }
    })
}

/// 从 Binance UM-Perp 公开接口拉取单币种最近 760 根已闭合 `1h` K 线（覆盖 30d/720h 宏观牛熊过滤与 72h/168h 趋势统计）`(symbol, open_ts_ms, close_px, quote_vol_usd, funding_bps)`。
async fn fetch_binance_closed_1h_klines(
    client: &reqwest::Client,
    symbol: &str,
    now_ms: i64,
) -> Option<Vec<(String, i64, f64, f64, f32)>> {
    let raw_sym = symbol.replace('/', "");
    let url = format!(
        "https://fapi.binance.com/fapi/v1/klines?symbol={raw_sym}&interval=1h&limit=760"
    );
    let resp = client.get(&url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let rows: Vec<Vec<serde_json::Value>> = resp.json().await.ok()?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        if r.len() < 8 {
            continue;
        }
        let open_ts = r[0].as_i64()?;
        let close_ts = r[6].as_i64().unwrap_or(open_ts + 3_599_999);
        if close_ts >= now_ms {
            continue;
        }
        let close_px: f64 = r[4].as_str()?.parse().ok()?;
        let qvol: f64 = r[7].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
        if close_px > 0.0 {
            out.push((symbol.to_string(), open_ts, close_px, qvol, 0.0));
        }
    }
    Some(out)
}
