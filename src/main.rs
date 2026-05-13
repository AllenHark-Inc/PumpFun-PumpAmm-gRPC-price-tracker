use std::path::PathBuf;

use anyhow::{Context, Result};
use solana_pumpfun_token_prices::{config, grpc, rpc, status, tracker, tui};
use tokio::sync::{mpsc, watch};
use tracing_subscriber::{EnvFilter, fmt};

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args();
    let cfg = config::load(&args.config_path)
        .with_context(|| format!("loading config from {}", args.config_path.display()))?;

    // Logging to a file — never stdout while the TUI owns the terminal.
    let log_file = std::fs::File::create(&cfg.logging.file)
        .with_context(|| format!("create log file {}", &cfg.logging.file))?;
    fmt()
        .with_writer(log_file)
        .with_env_filter(EnvFilter::try_new(&cfg.logging.level).unwrap_or_else(|_| EnvFilter::new("info")))
        .with_ansi(false)
        .init();

    tracing::info!(target: "boot", "starting solana_pumpfun_token_prices");

    let (event_tx, event_rx) = mpsc::channel(1024);
    let (lookup_req_tx, lookup_req_rx) = mpsc::channel(256);
    let (lookup_resp_tx, lookup_resp_rx) = mpsc::channel(256);
    let (snapshot_tx, snapshot_rx) = watch::channel(Vec::new());

    let grpc_cfg = cfg.grpc.clone();
    let rpc_cfg = cfg.rpc.clone();
    let tracker_cfg = cfg.tracker.clone();
    let display_cfg = cfg.display.clone();
    let shared_status = status::new_shared();

    let grpc_status = shared_status.clone();
    let rpc_status = shared_status.clone();
    let tracker_status = shared_status.clone();
    let tui_status = shared_status.clone();

    let grpc_handle = tokio::spawn(async move {
        if let Err(err) = grpc::run(grpc_cfg, event_tx, grpc_status).await {
            tracing::error!(%err, "gRPC task exited with error");
        }
    });
    let rpc_handle = tokio::spawn(async move {
        if let Err(err) = rpc::run(rpc_cfg, lookup_req_rx, lookup_resp_tx, rpc_status).await {
            tracing::error!(%err, "RPC task exited with error");
        }
    });
    let tracker_handle = tokio::spawn(async move {
        if let Err(err) = tracker::run(
            tracker_cfg, event_rx, lookup_req_tx, lookup_resp_rx, snapshot_tx, tracker_status,
        )
        .await
        {
            tracing::error!(%err, "tracker task exited with error");
        }
    });

    // TUI owns main; when it returns, the channels drop and worker tasks exit.
    let tui_result = tui::run(display_cfg, snapshot_rx, tui_status).await;

    grpc_handle.abort();
    rpc_handle.abort();
    tracker_handle.abort();

    tui_result
}

struct Args {
    config_path: PathBuf,
}

fn parse_args() -> Args {
    let mut config_path = PathBuf::from("config.toml");
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--config" | "-c" => {
                if let Some(p) = it.next() {
                    config_path = PathBuf::from(p);
                } else {
                    eprintln!("--config requires a path");
                    std::process::exit(2);
                }
            }
            "--help" | "-h" => {
                eprintln!("usage: solana_pumpfun_token_prices [--config <path>]");
                std::process::exit(0);
            }
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
    }
    Args { config_path }
}
