use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::geyser::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterTransactions, SubscribeRequestPing,
    subscribe_update::UpdateOneof,
};

use crate::config::GrpcCfg;
use crate::decode::{
    DecodedEvent, PUMPFUN_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, Pk, try_decode_event,
};
use crate::status::{self, GrpcState, SharedStatus};

pub async fn run(cfg: GrpcCfg, tx: mpsc::Sender<DecodedEvent>, status: SharedStatus) -> Result<()> {
    let pumpfun_b58 = bs58::encode(PUMPFUN_PROGRAM_ID).into_string();
    let pumpswap_b58 = bs58::encode(PUMPSWAP_PROGRAM_ID).into_string();

    let mut backoff = Duration::from_millis(500);
    let max_backoff = Duration::from_secs(30);

    loop {
        let reason: String = match run_once(&cfg, &pumpfun_b58, &pumpswap_b58, &tx, &status).await {
            Ok(()) => {
                info!("gRPC stream closed cleanly, reconnecting");
                backoff = Duration::from_millis(500);
                "stream closed".to_string()
            }
            Err(err) => {
                warn!(%err, ?backoff, "gRPC stream error, will reconnect after backoff");
                format!("{err:#}")
            }
        };
        status::set_grpc(
            &status,
            GrpcState::Backoff { reason, retry_at: Instant::now() + backoff },
        );
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(max_backoff);
    }
}

async fn run_once(
    cfg: &GrpcCfg,
    pumpfun_b58: &str,
    pumpswap_b58: &str,
    tx: &mpsc::Sender<DecodedEvent>,
    status: &SharedStatus,
) -> Result<()> {
    info!(endpoint = %cfg.endpoint, commitment = %cfg.commitment, "connecting to Yellowstone gRPC");
    status::set_grpc(status, GrpcState::Connecting);

    let mut builder = GeyserGrpcClient::build_from_shared(cfg.endpoint.clone())
        .context("invalid gRPC endpoint")?;
    if let Some(token) = cfg.x_token.as_deref()
        && !token.is_empty()
    {
        builder = builder.x_token(Some(token)).context("set x-token")?;
    }
    if cfg.endpoint.starts_with("https://") {
        builder = builder
            .tls_config(ClientTlsConfig::new().with_native_roots())
            .context("set tls config")?;
    }
    let mut client = builder
        .max_decoding_message_size(64 * 1024 * 1024)
        .connect()
        .await
        .context("connect")?;

    let commitment = parse_commitment(&cfg.commitment);

    let mut transactions = HashMap::new();
    transactions.insert(
        "pumpfun".into(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: Some(false),
            signature: None,
            account_include: vec![pumpfun_b58.to_string()],
            account_exclude: vec![],
            account_required: vec![],
        },
    );
    transactions.insert(
        "pumpswap".into(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: Some(false),
            signature: None,
            account_include: vec![pumpswap_b58.to_string()],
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

    info!("gRPC subscription established");
    status::set_grpc(status, GrpcState::Connected { since: Instant::now() });

    loop {
        let next = tokio::time::timeout(Duration::from_secs(60), stream.next()).await;
        let msg = match next {
            Ok(Some(item)) => item.context("stream item")?,
            Ok(None) => return Ok(()),
            Err(_) => {
                // No data for a minute — send a keepalive ping.
                debug!("no gRPC traffic for 60s, sending ping");
                let ping = SubscribeRequest {
                    ping: Some(SubscribeRequestPing { id: 1 }),
                    ..Default::default()
                };
                if sink.send(ping).await.is_err() {
                    return Ok(());
                }
                continue;
            }
        };

        match msg.update_oneof {
            Some(UpdateOneof::Transaction(t)) => handle_transaction(t, tx, status).await,
            Some(UpdateOneof::Ping(_)) => {
                let pong = SubscribeRequest {
                    ping: Some(SubscribeRequestPing { id: 1 }),
                    ..Default::default()
                };
                let _ = sink.send(pong).await;
            }
            Some(UpdateOneof::Pong(_)) => {}
            _ => {}
        }
    }
}

fn parse_commitment(s: &str) -> CommitmentLevel {
    match s {
        "confirmed" => CommitmentLevel::Confirmed,
        "finalized" => CommitmentLevel::Finalized,
        _ => CommitmentLevel::Processed,
    }
}

async fn handle_transaction(
    update: yellowstone_grpc_proto::geyser::SubscribeUpdateTransaction,
    tx: &mpsc::Sender<DecodedEvent>,
    status: &SharedStatus,
) {
    let Some(info) = update.transaction else { return };
    let Some(meta) = info.meta.as_ref() else { return };
    let Some(message) = info.transaction.as_ref().and_then(|t| t.message.as_ref()) else { return };

    // Build the full account-key array: header keys, then writable LUTs, then readonly LUTs.
    let mut keys: Vec<Pk> = Vec::with_capacity(
        message.account_keys.len()
            + meta.loaded_writable_addresses.len()
            + meta.loaded_readonly_addresses.len(),
    );
    let mut push = |buf: &[u8]| {
        if buf.len() == 32 {
            let mut k = [0u8; 32];
            k.copy_from_slice(buf);
            keys.push(k);
        }
    };
    for k in &message.account_keys {
        push(k);
    }
    for k in &meta.loaded_writable_addresses {
        push(k);
    }
    for k in &meta.loaded_readonly_addresses {
        push(k);
    }

    for inner in &meta.inner_instructions {
        for ix in &inner.instructions {
            let idx = ix.program_id_index as usize;
            let Some(pid) = keys.get(idx) else { continue };
            if pid != &PUMPFUN_PROGRAM_ID && pid != &PUMPSWAP_PROGRAM_ID {
                continue;
            }
            if let Some(ev) = try_decode_event(pid, &ix.data) {
                match tx.try_send(ev) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        status::record_event_dropped(status);
                        warn!("tracker event channel full; dropping event");
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => return,
                }
            }
        }
    }
}
