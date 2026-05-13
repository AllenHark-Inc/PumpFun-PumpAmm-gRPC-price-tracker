use std::time::Duration;

use anyhow::Result;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{commitment_config::CommitmentConfig, pubkey::Pubkey};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::config::RpcCfg;
use crate::decode::{METAPLEX_METADATA_PROGRAM_ID, Pk, try_decode_pool_account};
use crate::status::{self, SharedStatus};

#[derive(Debug)]
pub enum LookupReq {
    Mint(Pk),
    Pool(Pk),
}

#[derive(Debug, Clone)]
pub struct MintInfo {
    pub decimals: u8,
    pub symbol: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PoolInfo {
    pub base_mint: Pk,
    pub quote_mint: Pk,
    pub base_decimals: u8,
    pub quote_decimals: u8,
    pub base_symbol: Option<String>,
    pub quote_symbol: Option<String>,
}

#[derive(Debug)]
pub enum LookupResp {
    Mint(Pk, MintInfo),
    Pool(Pk, Option<PoolInfo>),
}

pub async fn run(
    cfg: RpcCfg,
    mut rx: mpsc::Receiver<LookupReq>,
    tx: mpsc::Sender<LookupResp>,
    status: SharedStatus,
) -> Result<()> {
    let client = RpcClient::new_with_timeout_and_commitment(
        cfg.endpoint.clone(),
        Duration::from_millis(cfg.timeout_ms),
        CommitmentConfig::confirmed(),
    );

    while let Some(req) = rx.recv().await {
        match req {
            LookupReq::Mint(mint) => {
                let info = resolve_mint(&client, &mint, &status).await;
                if tx.send(LookupResp::Mint(mint, info)).await.is_err() {
                    return Ok(());
                }
            }
            LookupReq::Pool(pool) => {
                let info = resolve_pool(&client, &pool, &status).await;
                if tx.send(LookupResp::Pool(pool, info)).await.is_err() {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

async fn resolve_mint(client: &RpcClient, mint: &Pk, status: &SharedStatus) -> MintInfo {
    let pubkey = Pubkey::new_from_array(*mint);
    status::rpc_inflight_inc(status);
    let decimals = match client.get_account_data(&pubkey).await {
        Ok(data) if data.len() >= 82 => {
            status::rpc_record_ok(status);
            data[44]
        }
        Ok(other) => {
            status::rpc_record_ok(status);
            debug!(?mint, len = other.len(), "mint account too short, defaulting decimals=6");
            6
        }
        Err(err) => {
            status::rpc_record_err(status, format!("mint: {err}"));
            debug!(?mint, %err, "mint account fetch failed, defaulting decimals=6");
            6
        }
    };
    status::rpc_inflight_dec(status);

    let symbol = fetch_metadata_symbol(client, mint, status).await;
    MintInfo { decimals, symbol }
}

async fn fetch_metadata_symbol(client: &RpcClient, mint: &Pk, status: &SharedStatus) -> Option<String> {
    let mint_pk = Pubkey::new_from_array(*mint);
    let metaplex = Pubkey::new_from_array(METAPLEX_METADATA_PROGRAM_ID);
    let (metadata_pda, _bump) = Pubkey::find_program_address(
        &[b"metadata", metaplex.as_ref(), mint_pk.as_ref()],
        &metaplex,
    );

    status::rpc_inflight_inc(status);
    let result = client.get_account_data(&metadata_pda).await;
    status::rpc_inflight_dec(status);
    let data = match result {
        Ok(d) => {
            status::rpc_record_ok(status);
            d
        }
        Err(err) => {
            // Many mints have no Metaplex metadata; don't pollute the status with these.
            debug!(?mint, %err, "metadata account fetch failed (often expected)");
            return None;
        }
    };
    parse_metaplex_symbol(&data)
}

fn parse_metaplex_symbol(data: &[u8]) -> Option<String> {
    // Layout: 1 byte key + 32 update_authority + 32 mint
    // + borsh string name (u32 LE len + utf8)
    // + borsh string symbol (u32 LE len + utf8)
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

async fn resolve_pool(client: &RpcClient, pool: &Pk, status: &SharedStatus) -> Option<PoolInfo> {
    let pubkey = Pubkey::new_from_array(*pool);
    status::rpc_inflight_inc(status);
    let result = client.get_account_data(&pubkey).await;
    status::rpc_inflight_dec(status);
    let data = match result {
        Ok(d) => {
            status::rpc_record_ok(status);
            d
        }
        Err(err) => {
            status::rpc_record_err(status, format!("pool: {err}"));
            warn!(?pool, %err, "pool account fetch failed");
            return None;
        }
    };
    let pool_acc = try_decode_pool_account(&data)?;

    let base_info = resolve_mint(client, &pool_acc.base_mint, status).await;
    let quote_info = resolve_mint(client, &pool_acc.quote_mint, status).await;

    Some(PoolInfo {
        base_mint: pool_acc.base_mint,
        quote_mint: pool_acc.quote_mint,
        base_decimals: base_info.decimals,
        quote_decimals: quote_info.decimals,
        base_symbol: base_info.symbol,
        quote_symbol: quote_info.symbol,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_metaplex_symbol() {
        // Mock layout: 1 key + 32 update_auth + 32 mint
        // + name "Wrapped SOL" (len 11)
        // + symbol "SOL" with trailing NULs (len 10, "SOL\0\0\0\0\0\0\0")
        let mut data = vec![0u8; 1 + 32 + 32];
        let name = "Wrapped SOL";
        data.extend_from_slice(&(name.len() as u32).to_le_bytes());
        data.extend_from_slice(name.as_bytes());
        let padded_symbol = b"SOL\0\0\0\0\0\0\0";
        data.extend_from_slice(&(padded_symbol.len() as u32).to_le_bytes());
        data.extend_from_slice(padded_symbol);

        assert_eq!(parse_metaplex_symbol(&data), Some("SOL".to_string()));
    }

    #[test]
    fn rejects_short_metadata() {
        assert_eq!(parse_metaplex_symbol(&[0u8; 4]), None);
    }
}
