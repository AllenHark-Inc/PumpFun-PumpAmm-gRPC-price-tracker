//! Track one PumpSwap pool's price live.
//!
//! Usage: track_pumpswap <POOL_PUBKEY> [--config <path>]
//!
//! Performs an initial RPC read of the pool account to learn base/quote mints
//! and their decimals, then streams every BuyEvent / SellEvent for the pool
//! over Yellowstone gRPC and prints the post-trade price.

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
        DecodedEvent, METAPLEX_METADATA_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, Pk, PoolDecodeError,
        decode_pool_account, try_decode_event,
    },
};

struct Args {
    pool: Pubkey,
    config_path: PathBuf,
}

fn parse_args() -> Result<Args> {
    let mut config_path = PathBuf::from("config.toml");
    let mut pool: Option<Pubkey> = None;
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--config" | "-c" => {
                let p = it.next().context("--config requires a path")?;
                config_path = PathBuf::from(p);
            }
            "--help" | "-h" => {
                eprintln!("usage: track_pumpswap <POOL> [--config <path>]");
                std::process::exit(0);
            }
            other if other.starts_with("--") => bail!("unknown flag: {other}"),
            other => {
                pool = Some(other.parse::<Pubkey>().with_context(|| format!("parse pool {other:?}"))?);
            }
        }
    }
    let Some(pool) = pool else {
        bail!("missing required <POOL> argument. usage: track_pumpswap <POOL> [--config <path>]");
    };
    Ok(Args { pool, config_path })
}

#[derive(Clone)]
struct ResolvedPool {
    pool: Pubkey,
    base_mint: Pubkey,
    quote_mint: Pubkey,
    base_decimals: u8,
    quote_decimals: u8,
    base_symbol: Option<String>,
    quote_symbol: Option<String>,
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

    let rpc = RpcClient::new_with_timeout_and_commitment(
        cfg.rpc.endpoint.clone(),
        Duration::from_millis(cfg.rpc.timeout_ms),
        CommitmentConfig::confirmed(),
    );

    let resolved = resolve_pool(&rpc, args.pool).await?;
    println!(
        "tracking PumpSwap pool        : {}\n              base mint     : {} ({}, {} decimals)\n              quote mint    : {} ({}, {} decimals)",
        resolved.pool,
        resolved.base_mint,
        resolved.base_symbol.as_deref().unwrap_or("?"),
        resolved.base_decimals,
        resolved.quote_mint,
        resolved.quote_symbol.as_deref().unwrap_or("?"),
        resolved.quote_decimals,
    );

    println!("{} subscribing to Yellowstone for swaps…", ts_now());
    run_subscribe(&cfg, resolved).await
}

async fn resolve_pool(rpc: &RpcClient, pool: Pubkey) -> Result<ResolvedPool> {
    let data = rpc
        .get_account_data(&pool)
        .await
        .with_context(|| format!("fetch pool account {pool}"))?;
    let pool_acc = decode_pool_account(&data).map_err(|err| match err {
        PoolDecodeError::WrongDiscriminator { seen } => anyhow::anyhow!(
            "{pool} is not a PumpSwap Pool account (data {} bytes, first 8 bytes [{}]). \
             Expected discriminator [241,154,109,4,17,177,109,188]. \
             Make sure you passed the POOL address, not a mint address.",
            data.len(),
            seen.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(",")
        ),
        PoolDecodeError::TooShort { len } => {
            anyhow::anyhow!("{pool}: account data too short ({len} bytes)")
        }
        PoolDecodeError::Borsh(e) => anyhow::anyhow!(
            "{pool}: discriminator matched but Pool body failed to decode ({e}). \
             Account is {} bytes — please open an issue with this output.",
            data.len()
        ),
    })?;

    let base_pk = Pubkey::new_from_array(pool_acc.base_mint);
    let quote_pk = Pubkey::new_from_array(pool_acc.quote_mint);

    let (base_decimals, base_symbol) = fetch_mint(rpc, &base_pk).await;
    let (quote_decimals, quote_symbol) = fetch_mint(rpc, &quote_pk).await;

    Ok(ResolvedPool {
        pool,
        base_mint: base_pk,
        quote_mint: quote_pk,
        base_decimals,
        quote_decimals,
        base_symbol,
        quote_symbol,
    })
}

async fn fetch_mint(rpc: &RpcClient, mint: &Pubkey) -> (u8, Option<String>) {
    let decimals = match rpc.get_account_data(mint).await {
        Ok(d) if d.len() >= 82 => d[44],
        _ => 6,
    };
    let metaplex = Pubkey::new_from_array(METAPLEX_METADATA_PROGRAM_ID);
    let (pda, _bump) = Pubkey::find_program_address(
        &[b"metadata", metaplex.as_ref(), mint.as_ref()],
        &metaplex,
    );
    let symbol = match rpc.get_account_data(&pda).await {
        Ok(d) => parse_metaplex_symbol(&d),
        Err(_) => None,
    };
    (decimals, symbol)
}

fn parse_metaplex_symbol(data: &[u8]) -> Option<String> {
    let mut cursor = 1 + 32 + 32;
    let _name = read_borsh_string(data, &mut cursor)?;
    let symbol = read_borsh_string(data, &mut cursor)?;
    let trimmed: String = symbol.trim_end_matches('\0').trim().to_string();
    if trimmed.is_empty() { None } else { Some(trimmed) }
}

fn read_borsh_string(data: &[u8], cursor: &mut usize) -> Option<String> {
    if data.len() < *cursor + 4 {
        return None;
    }
    let len = u32::from_le_bytes(data[*cursor..*cursor + 4].try_into().ok()?) as usize;
    *cursor += 4;
    if data.len() < *cursor + len {
        return None;
    }
    let bytes = data[*cursor..*cursor + len].to_vec();
    *cursor += len;
    String::from_utf8(bytes).ok()
}

async fn run_subscribe(cfg: &config::Config, pool: ResolvedPool) -> Result<()> {
    let pool_pk: Pk = pool.pool.to_bytes();
    let pool_b58 = pool.pool.to_string();
    let mut backoff = Duration::from_millis(500);

    loop {
        match subscribe_once(cfg, &pool_pk, &pool_b58, &pool).await {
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

async fn subscribe_once(
    cfg: &config::Config,
    pool_pk: &Pk,
    pool_b58: &str,
    pool_meta: &ResolvedPool,
) -> Result<()> {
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
        "this_pool".into(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: Some(false),
            signature: None,
            account_include: vec![pool_b58.to_string()],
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
            handle_tx(t, pool_pk, pool_meta);
        }
    }
}

fn handle_tx(
    update: yellowstone_grpc_proto::geyser::SubscribeUpdateTransaction,
    pool_pk: &Pk,
    pool_meta: &ResolvedPool,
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
            if pid != &PUMPSWAP_PROGRAM_ID {
                continue;
            }
            let Some(ev) = try_decode_event(pid, &ix.data) else { continue };
            match ev {
                DecodedEvent::AmmBuy(e) if &e.pool == pool_pk => {
                    print_swap("BUY ", "▲", e.pool_quote_token_reserves, e.pool_base_token_reserves, e.quote_amount_in, e.base_amount_out, e.user, pool_meta);
                }
                DecodedEvent::AmmSell(e) if &e.pool == pool_pk => {
                    print_swap("SELL", "▼", e.pool_quote_token_reserves, e.pool_base_token_reserves, e.quote_amount_out, e.base_amount_in, e.user, pool_meta);
                }
                _ => {}
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn print_swap(
    side: &str,
    arrow: &str,
    pool_quote_reserves: u64,
    pool_base_reserves: u64,
    quote_amount: u64,
    base_amount: u64,
    user: Pk,
    meta: &ResolvedPool,
) {
    let price = compute_price(
        pool_quote_reserves,
        pool_base_reserves,
        meta.quote_decimals,
        meta.base_decimals,
    );
    let qf = quote_amount as f64 / 10f64.powi(meta.quote_decimals as i32);
    let bf = base_amount as f64 / 10f64.powi(meta.base_decimals as i32);
    println!(
        "{} SWAP    {} {}  price={} {}/{}  qty {:.6} {} for {:.6} {}  by={}",
        ts_now(),
        side,
        arrow,
        fmt_price(price),
        meta.quote_symbol.as_deref().unwrap_or("Q"),
        meta.base_symbol.as_deref().unwrap_or("B"),
        bf,
        meta.base_symbol.as_deref().unwrap_or("B"),
        qf,
        meta.quote_symbol.as_deref().unwrap_or("Q"),
        bs58::encode(user).into_string(),
    );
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
