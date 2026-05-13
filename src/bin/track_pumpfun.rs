//! Track one pump.fun bonding-curve token's price live.
//!
//! Usage: track_pumpfun <MINT_PUBKEY> [--config <path>]
//!
//! Prints the initial price from an RPC read, then streams every TradeEvent
//! / CreateEvent / CompleteEvent for the given mint as they arrive over
//! Yellowstone gRPC.

use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use futures::{SinkExt, StreamExt};
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{commitment_config::CommitmentConfig, pubkey::Pubkey};
use tracing_subscriber::{EnvFilter, fmt};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::geyser::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterTransactions, SubscribeRequestPing,
    subscribe_update::UpdateOneof,
};

use solana_pumpfun_token_prices::{
    config,
    decode::{
        DecodedEvent, PUMPFUN_PROGRAM_ID, Pk, try_decode_bonding_curve_account, try_decode_event,
    },
};

struct Args {
    mint: Pubkey,
    config_path: PathBuf,
}

fn parse_args() -> Result<Args> {
    let mut config_path = PathBuf::from("config.toml");
    let mut mint: Option<Pubkey> = None;
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--config" | "-c" => {
                let p = it.next().context("--config requires a path")?;
                config_path = PathBuf::from(p);
            }
            "--help" | "-h" => {
                eprintln!("usage: track_pumpfun <MINT> [--config <path>]");
                std::process::exit(0);
            }
            other if other.starts_with("--") => bail!("unknown flag: {other}"),
            other => {
                mint = Some(other.parse::<Pubkey>().with_context(|| format!("parse mint {other:?}"))?);
            }
        }
    }
    let Some(mint) = mint else {
        bail!("missing required <MINT> argument. usage: track_pumpfun <MINT> [--config <path>]");
    };
    Ok(Args { mint, config_path })
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args()?;
    let cfg = config::load(&args.config_path)
        .with_context(|| format!("loading config from {}", args.config_path.display()))?;

    fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(EnvFilter::try_new(&cfg.logging.level).unwrap_or_else(|_| EnvFilter::new("info")))
        .with_ansi(true)
        .init();

    let pumpfun_pk = Pubkey::new_from_array(PUMPFUN_PROGRAM_ID);
    let (bc_pda, _bump) =
        Pubkey::find_program_address(&[b"bonding-curve", args.mint.as_ref()], &pumpfun_pk);

    println!(
        "tracking pump.fun mint        : {}\n              bonding curve : {}",
        args.mint, bc_pda
    );

    // ----- initial RPC fetch -----
    let rpc = RpcClient::new_with_timeout_and_commitment(
        cfg.rpc.endpoint.clone(),
        Duration::from_millis(cfg.rpc.timeout_ms),
        CommitmentConfig::confirmed(),
    );
    match rpc.get_account_data(&bc_pda).await {
        Ok(data) => match try_decode_bonding_curve_account(&data) {
            Some(bc) => {
                let price = compute_price(bc.virtual_quote_reserves, bc.virtual_token_reserves, 9, 6);
                let quote_label = bc
                    .quote_mint
                    .map(|q| bs58::encode(q).into_string())
                    .unwrap_or_else(|| "SOL (implicit)".to_string());
                println!(
                    "{} INITIAL  complete={}  vqr={}  vtr={}  price={}  quote={}  layout={}B",
                    ts_now(),
                    bc.complete,
                    bc.virtual_quote_reserves,
                    bc.virtual_token_reserves,
                    fmt_price(price),
                    quote_label,
                    bc.raw_len,
                );
                if bc.complete {
                    println!("note: bonding curve is complete — switch to track_pumpswap for live AMM price");
                }
            }
            None => println!(
                "{} INITIAL  bonding curve account present ({} bytes) but failed to decode",
                ts_now(),
                data.len()
            ),
        },
        Err(err) => println!("{} INITIAL  no bonding curve account yet ({err})", ts_now()),
    }

    // ----- live subscribe -----
    println!("{} subscribing to Yellowstone for trades…", ts_now());
    run_subscribe(&cfg, args.mint).await
}

async fn run_subscribe(cfg: &config::Config, target_mint: Pubkey) -> Result<()> {
    let target_pk: Pk = target_mint.to_bytes();
    let target_b58 = target_mint.to_string();
    let mut backoff = Duration::from_millis(500);

    loop {
        match subscribe_once(cfg, &target_pk, &target_b58).await {
            Ok(()) => {
                eprintln!("{} stream closed, reconnecting", ts_now());
                backoff = Duration::from_millis(500);
            }
            Err(err) => {
                eprintln!("{} stream error: {err:#}; reconnecting in {backoff:?}", ts_now());
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

async fn subscribe_once(cfg: &config::Config, target_pk: &Pk, target_b58: &str) -> Result<()> {
    let mut builder = GeyserGrpcClient::build_from_shared(cfg.grpc.endpoint.clone())
        .context("invalid gRPC endpoint")?;
    if let Some(t) = cfg.grpc.x_token.as_deref()
        && !t.is_empty()
    {
        builder = builder.x_token(Some(t)).context("set x-token")?;
    }
    if cfg.grpc.endpoint.starts_with("https://") {
        builder = builder
            .tls_config(ClientTlsConfig::new().with_native_roots())
            .context("set tls config")?;
    }
    let mut client = builder
        .max_decoding_message_size(64 * 1024 * 1024)
        .connect()
        .await
        .context("connect")?;

    let commitment = match cfg.grpc.commitment.as_str() {
        "confirmed" => CommitmentLevel::Confirmed,
        "finalized" => CommitmentLevel::Finalized,
        _ => CommitmentLevel::Processed,
    };

    let mut transactions = std::collections::HashMap::new();
    transactions.insert(
        "this_mint".into(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: Some(false),
            signature: None,
            account_include: vec![target_b58.to_string()],
            account_exclude: vec![],
            account_required: vec![],
        },
    );

    let request = SubscribeRequest {
        transactions,
        commitment: Some(commitment as i32),
        ..Default::default()
    };

    let (mut sink, mut stream) = client
        .subscribe_with_request(Some(request))
        .await
        .context("subscribe")?;
    eprintln!("{} subscription established", ts_now());

    loop {
        let next = tokio::time::timeout(Duration::from_secs(60), stream.next()).await;
        let msg = match next {
            Ok(Some(item)) => item.context("stream item")?,
            Ok(None) => return Ok(()),
            Err(_) => {
                let _ = sink
                    .send(SubscribeRequest {
                        ping: Some(SubscribeRequestPing { id: 1 }),
                        ..Default::default()
                    })
                    .await;
                continue;
            }
        };

        if let Some(UpdateOneof::Transaction(t)) = msg.update_oneof {
            handle_tx(t, target_pk);
        }
    }
}

fn handle_tx(
    update: yellowstone_grpc_proto::geyser::SubscribeUpdateTransaction,
    target_pk: &Pk,
) {
    let Some(info) = update.transaction else { return };
    let Some(meta) = info.meta.as_ref() else { return };
    let Some(message) = info.transaction.as_ref().and_then(|t| t.message.as_ref()) else { return };

    let mut keys: Vec<Pk> = Vec::new();
    for k in message
        .account_keys
        .iter()
        .chain(meta.loaded_writable_addresses.iter())
        .chain(meta.loaded_readonly_addresses.iter())
    {
        if k.len() == 32 {
            let mut a = [0u8; 32];
            a.copy_from_slice(k);
            keys.push(a);
        }
    }

    for inner in &meta.inner_instructions {
        for ix in &inner.instructions {
            let idx = ix.program_id_index as usize;
            let Some(pid) = keys.get(idx) else { continue };
            if pid != &PUMPFUN_PROGRAM_ID {
                continue;
            }
            let Some(ev) = try_decode_event(pid, &ix.data) else { continue };
            match ev {
                DecodedEvent::PumpTrade(e) if &e.mint == target_pk => {
                    let price = compute_price(
                        e.virtual_quote_reserves,
                        e.virtual_token_reserves,
                        9,
                        6,
                    );
                    println!(
                        "{} TRADE   {} {}  price={}  vqr={}  vtr={}  qty={}  by={}",
                        ts_now(),
                        if e.is_buy { "BUY " } else { "SELL" },
                        if e.is_buy { "▲" } else { "▼" },
                        fmt_price(price),
                        e.virtual_quote_reserves,
                        e.virtual_token_reserves,
                        e.token_amount,
                        bs58::encode(e.user).into_string(),
                    );
                }
                DecodedEvent::PumpCreate(e) if &e.mint == target_pk => {
                    let price = compute_price(
                        e.virtual_quote_reserves,
                        e.virtual_token_reserves,
                        9,
                        6,
                    );
                    println!(
                        "{} CREATE  symbol={:?}  price={}  creator={}",
                        ts_now(),
                        e.symbol,
                        fmt_price(price),
                        bs58::encode(e.creator).into_string(),
                    );
                }
                DecodedEvent::PumpComplete(e) if &e.mint == target_pk => {
                    println!(
                        "{} COMPLETE  bonding curve graduated — switch to track_pumpswap",
                        ts_now()
                    );
                    let _ = e;
                }
                _ => {}
            }
        }
    }
}

fn compute_price(quote_reserves: u64, base_reserves: u64, qd: u8, bd: u8) -> f64 {
    if base_reserves == 0 {
        return 0.0;
    }
    let q = quote_reserves as f64 / 10f64.powi(qd as i32);
    let b = base_reserves as f64 / 10f64.powi(bd as i32);
    if b == 0.0 { 0.0 } else { q / b }
}

fn fmt_price(p: f64) -> String {
    if p == 0.0 || !p.is_finite() {
        "—".into()
    } else if p >= 1.0 {
        format!("{p:.6}")
    } else if p >= 1e-6 {
        format!("{p:.9}")
    } else {
        format!("{p:.3e}")
    }
}

fn ts_now() -> String {
    let _ = Instant::now();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let h = (secs % 86400) / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!("[{h:02}:{m:02}:{s:02}]")
}
