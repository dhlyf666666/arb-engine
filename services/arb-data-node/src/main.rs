//! 专职数据湖采集节点（`arb-data-node`）二进制入口（默认监听 `127.0.0.1:9093`）。
//! 支持两个一次性运维子命令：
//! - `pull-public-history`：拉取多交易所 90 天公开历史数据并归档至 OSS + 生成受控验证数据集；
//! - `backfill-feature-store`：将既有 `features_*.parquet` 上传 OSS 并执行 GBDT 门禁重训与推送。

use std::env;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use clap::{Parser, Subcommand};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use arb_config::{ConfigManager, SystemConfig};
use arb_data_node::{
    build_bounded_http_client, build_data_node_router, DataNodeConfig, DataNodeDaemon,
};
use arb_lake::{
    HistoryHarvestConfig, OssClient, OssConfig, PublicHistoryHarvester, DEFAULT_HARVEST_COINS,
};
use arb_state::subscription::{DepthTier, SubscriptionGovernor, SubscriptionGovernorConfig};
use arb_strategy::quant::ml_trainer::QuantAutoTrainer;
use arb_types::{sign_cluster_request_v2, ClusterPrincipalRole, PromotedGbdtModelPushRequest};
use arb_venues::catalog::InstrumentCatalog;
use arb_venues::market::{spawn_governed_market_feeds, WorkerMarketFeedContext};

#[derive(Debug, Parser)]
#[command(
    name = "arb-data-node",
    version = "1.0.0",
    about = "ArbitrageOS Dedicated Market Data Lake Recorder, Feature Builder, GBDT Trainer & OSS Archiver"
)]
struct DataNodeCli {
    #[command(subcommand)]
    command: Option<DataNodeSubcommand>,

    #[arg(long, default_value = "data-node-sg-prod-01")]
    node_id: String,

    #[arg(long, default_value = "ap-southeast-1")]
    region: String,

    #[arg(long, default_value = "apse1-az1")]
    zone: String,

    #[arg(long, default_value = "http://127.0.0.1:8080")]
    control_url: String,

    #[arg(long, default_value = "127.0.0.1")]
    listen_host: String,

    #[arg(long, default_value_t = 9093)]
    listen_port: u16,

    #[arg(long, default_value = "/opt/arbitrage/spool")]
    spool_dir: PathBuf,

    #[arg(long, default_value_t = 50)]
    bbo_min_interval_ms: i64,
}

#[derive(Debug, Subcommand)]
enum DataNodeSubcommand {
    /// 拉取多交易所公开历史数据（Binance / Hyperliquid / OKX / Bybit / Hotcoin），转换归档 OSS 并构建验证数据集。
    PullPublicHistory {
        #[arg(long, default_value_t = 75)]
        days: u32,
        #[arg(long, default_value = "/opt/arbitrage/history-work")]
        work_dir: PathBuf,
        #[arg(long, default_value = "bn_hl_75d_1m_archive")]
        out_dataset: String,
        #[arg(long, default_value_t = 1)]
        sample_interval_minutes: u32,
        #[arg(long, default_value_t = 1)]
        include_bybit_ob200_days: u32,
        #[arg(long, default_value_t = false)]
        skip_oss_upload: bool,
        #[arg(long)]
        coins: Option<String>,
    },
    /// 上传既有 5s `features_*.parquet` 至 OSS，并立即执行 4 段式 Purged-Embargo GBDT 训练与推送。
    BackfillFeatureStore {
        #[arg(long)]
        source_dir: PathBuf,
        #[arg(long, default_value = "data-tyo-prod-01")]
        node_id: String,
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        control_url: String,
        #[arg(long, default_value_t = false)]
        skip_oss_upload: bool,
        #[arg(long, default_value_t = false)]
        skip_push: bool,
    },
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,arb_data_node=info,arb_lake=info")),
        )
        .with_target(false)
        .compact()
        .init();

    let args = DataNodeCli::parse();
    if let Some(cmd) = args.command {
        return run_subcommand(cmd).await;
    }
    let cluster_secret = env::var("ARB_CLUSTER_SECRET")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            warn!("ARB_CLUSTER_SECRET not set; using local dev fallback in arb-data-node");
            "arb-cluster-hmac-v3-default".to_string()
        });
    let mut base_cfg = SystemConfig::worker_default();
    let has_astralx_key = env::var("ASTRALX_API_KEY")
        .ok()
        .is_some_and(|v| !v.trim().is_empty());
    // 启动初期强制关闭全部 6 所公共行情开关，严格等待控制面签发有效 IngestionShardLease 后按需启用！
    base_cfg.exchanges.binance.enabled = false;
    base_cfg.exchanges.okx.enabled = false;
    base_cfg.exchanges.bybit.enabled = false;
    base_cfg.exchanges.astralx.enabled = false;
    base_cfg.exchanges.hotcoin.enabled = false;
    base_cfg.exchanges.hyperliquid.enabled = false;
    let config_mgr = ConfigManager::new_in_memory(base_cfg);
    let catalog = InstrumentCatalog::new();
    if let Ok(n) = catalog.sync_live_exchange_specs().await {
        info!(synced_specs = n, "arb-data-node 预同步交易所合约乘数与交易对目录完成");
    }
    let data_gov = SubscriptionGovernor::new(SubscriptionGovernorConfig {
        default_depth_tier: DepthTier::L2Incremental50,
        ..Default::default()
    });
    let daemon = DataNodeDaemon::start(
        DataNodeConfig {
            node_id: args.node_id.clone(),
            region: args.region.clone(),
            zone: args.zone,
            control_url: args.control_url,
            cluster_secret,
            spool_dir: args.spool_dir,
            bbo_min_interval_ms: args.bbo_min_interval_ms,
            has_astralx_key,
        },
        config_mgr.clone(),
        catalog.clone(),
        data_gov.clone(),
    )?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let feed_handles = spawn_governed_market_feeds(
        WorkerMarketFeedContext {
            config_mgr,
            store: daemon.store.clone(),
            sim_controller: arb_venues::market::simulator::SimulationController::new(),
            vault: None,
            catalog: Some(catalog.clone()),
            extra_symbols_provider: None,
            skip_exchange_ws_predicate: Some(daemon.skip_exchange_ws_predicate()),
        },
        Some(data_gov),
        &shutdown_rx,
    );
    let cat_refresh = catalog;
    let mut cat_sd = shutdown_rx.clone();
    let cat_handle = tokio::spawn(async move {
        let mut hourly = tokio::time::interval(std::time::Duration::from_secs(3600));
        hourly.tick().await;
        loop {
            tokio::select! {
                _ = cat_sd.changed() => break,
                _ = hourly.tick() => {
                    let _ = cat_refresh.sync_live_exchange_specs().await;
                }
            }
        }
    });
    let loop_handles = daemon.spawn_background_loops(shutdown_rx);

    let addr: SocketAddr = format!("{}:{}", args.listen_host, args.listen_port).parse()?;
    let listener = TcpListener::bind(addr).await?;
    info!(
        "Dedicated arb-data-node listening on http://{} (node_id={}, region={})",
        addr, daemon.cfg.node_id, daemon.cfg.region
    );

    let app = build_data_node_router(daemon);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            wait_for_shutdown_signal().await;
            let _ = shutdown_tx.send(true);
        })
        .await?;

    let _ = cat_handle.await;
    for h in loop_handles {
        let _ = h.await;
    }
    for h in feed_handles {
        let _ = h.await;
    }
    Ok(())
}

async fn run_subcommand(cmd: DataNodeSubcommand) -> Result<()> {
    let oss = OssClient::new(OssConfig::from_env())?;
    match cmd {
        DataNodeSubcommand::PullPublicHistory {
            days,
            work_dir,
            out_dataset,
            sample_interval_minutes,
            include_bybit_ob200_days,
            skip_oss_upload,
            coins,
        } => {
            let coin_list = coins
                .map(|raw| {
                    raw.split(',')
                        .map(|s| s.trim().to_ascii_uppercase())
                        .filter(|s| !s.is_empty())
                        .collect()
                })
                .unwrap_or_else(|| DEFAULT_HARVEST_COINS.iter().map(|s| (*s).to_string()).collect());
            let harvester = PublicHistoryHarvester::new(
                oss,
                HistoryHarvestConfig {
                    days,
                    coins: coin_list,
                    work_dir,
                    out_dataset_name: out_dataset,
                    include_bybit_ob200_days,
                    skip_oss_upload,
                    sample_interval_minutes,
                },
            )?;
            let report = harvester.run_full_harvest().await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        DataNodeSubcommand::BackfillFeatureStore {
            source_dir,
            node_id,
            control_url,
            skip_oss_upload,
            skip_push,
        } => {
            let mut uploaded = 0u64;
            let mut uploaded_bytes = 0u64;
            if !skip_oss_upload && oss.is_enabled() {
                for entry in fs::read_dir(&source_dir)? {
                    let entry = entry?;
                    let path = entry.path();
                    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
                    if !name.ends_with(".parquet") {
                        continue;
                    }
                    let key = format!("v1/dataset=feature_store/backfill/{name}");
                    let body = fs::read(&path)?;
                    let receipt = oss
                        .put_object_immutable(&key, body, "application/octet-stream")
                        .await?;
                    uploaded += 1;
                    uploaded_bytes += receipt.size_bytes;
                }
            }
            let trainer = QuantAutoTrainer::new_with_options(source_dir.clone(), true, 1200, 0, 900_000);
            let now_ms = Utc::now().timestamp_millis();
            let status = trainer.run_training_sync(now_ms)?;
            let mut pushed = false;
            if !skip_push && status.gate_passed {
                if let Some(model) = trainer.active_model() {
                    let cluster_secret = env::var("ARB_CLUSTER_SECRET")
                        .ok()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_default();
                    if !cluster_secret.is_empty() {
                        let model_json = model.to_json_string()?;
                        let dataset_sha = arb_lake::sha256_hex_bytes(model_json.as_bytes());
                        let oss_key = if !skip_oss_upload && oss.is_enabled() {
                            let key = format!(
                                "v1/dataset=models/gbdt/gen={}/active_gbdt_model.json",
                                model.generation
                            );
                            let _ = oss
                                .put_object_immutable(
                                    &key,
                                    model_json.as_bytes().to_vec(),
                                    "application/json",
                                )
                                .await;
                            key
                        } else {
                            String::new()
                        };
                        let req_body = PromotedGbdtModelPushRequest {
                            node_id: node_id.clone(),
                            lease_epoch: 1,
                            generation: model.generation,
                            model_json,
                            oss_model_key: oss_key,
                            dataset_sha256: dataset_sha,
                            trained_at_ms: model.trained_at_ms,
                        };
                        let path = "/api/v1/cluster/internal/data-node/promoted-model";
                        let body = serde_json::to_vec(&req_body)?;
                        let signed = sign_cluster_request_v2(
                            &cluster_secret,
                            ClusterPrincipalRole::DataNode,
                            &node_id,
                            now_ms,
                            "POST",
                            path,
                            &body,
                        )
                        .map_err(|e| anyhow::anyhow!(e))?;
                        let url = format!("{}{}", control_url.trim_end_matches('/'), path);
                        let client = build_bounded_http_client(Duration::from_secs(15))?;
                        let mut req = client
                            .post(&url)
                            .header("content-type", "application/json");
                        for (k, v) in signed.as_header_pairs() {
                            req = req.header(k, v);
                        }
                        let resp = req.body(body).send().await?;
                        pushed = resp.status().is_success();
                    }
                }
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "uploaded_objects": uploaded,
                    "uploaded_bytes": uploaded_bytes,
                    "ml_status": status,
                    "pushed_to_control_plane": pushed,
                }))?
            );
            Ok(())
        }
    }
}

/// 同时监听 `SIGINT` (`Ctrl+C`) 与 Unix `SIGTERM`，确保 `systemd` 停止时安全排空封片与上传队列。
async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("arb-data-node received SIGINT, draining spooler & archiver");
            }
            _ = sigterm.recv() => {
                info!("arb-data-node received SIGTERM, draining spooler & archiver");
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        info!("arb-data-node received Ctrl+C, draining spooler & archiver");
    }
}
