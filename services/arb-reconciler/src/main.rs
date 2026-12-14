//! `arb-reconciler` 独立后台对账守护进程入口（默认监听 `127.0.0.1:9092`）。

use std::net::SocketAddr;

use anyhow::Result;
use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use arb_reconciler::{build_reconciler_router, ReconcilerConfig, ReconcilerDaemonState};

#[derive(Debug, Parser)]
#[command(
    name = "arb-reconciler",
    version = "5.0.0",
    about = "ArbitrageOS Fault-Isolated Six-Venue Ledger & Wallet Reconciler Daemon (:9092)"
)]
struct CliArgs {
    /// Unique reconciler instance identifier
    #[arg(long, default_value = "reconciler-sg-prod-01")]
    reconciler_id: String,

    /// Control-Plane upstream origin
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    control_url: String,

    /// Poll interval in seconds for 6-venue REST ledger & balance reconciliation
    #[arg(long, default_value_t = 20)]
    poll_interval_secs: u64,

    /// Health & Prometheus metrics bind host
    #[arg(long, default_value = "127.0.0.1")]
    listen_host: String,

    /// Health & Prometheus metrics bind port
    #[arg(long, default_value_t = 9092)]
    listen_port: u16,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,arb_reconciler=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();

    let args = CliArgs::parse();
    let cfg = ReconcilerConfig::from_args(
        args.reconciler_id,
        args.control_url,
        args.poll_interval_secs,
    );

    let strict_secrets = std::env::var("ARB_STRICT_SECRETS")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if cfg.is_using_default_cluster_secret() {
        if strict_secrets {
            anyhow::bail!(
                "ARB_STRICT_SECRETS=true: ARB_CLUSTER_SECRET must be explicitly configured for arb-reconciler"
            );
        }
        warn!(
            "Security Notice: ARB_CLUSTER_SECRET is using local dev fallback in arb-reconciler"
        );
    }

    let state = ReconcilerDaemonState::new(cfg)?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let loop_handle = state.spawn_reconcile_loop(shutdown_rx);

    let addr: SocketAddr = format!("{}:{}", args.listen_host, args.listen_port).parse()?;
    let listener = TcpListener::bind(addr).await?;
    info!(
        "Standalone arb-reconciler listening on http://{} (role=reconciler, poll_interval={}s)",
        addr, state.config.poll_interval_secs
    );

    let app = build_reconciler_router(state);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            wait_for_shutdown_signal().await;
            let _ = shutdown_tx.send(true);
        })
        .await?;

    let _ = loop_handle.await;
    Ok(())
}

/// 监听进程退出信号（同时处理 `SIGINT`/`Ctrl+C` 与 Unix `SIGTERM`），确保 systemd 停机优雅排空对账任务。
async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install SIGTERM signal handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("arb-reconciler received SIGINT (Ctrl+C), initiating graceful shutdown");
            }
            _ = sigterm.recv() => {
                info!("arb-reconciler received SIGTERM, initiating graceful shutdown");
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        info!("arb-reconciler received Ctrl+C, initiating graceful shutdown");
    }
}
