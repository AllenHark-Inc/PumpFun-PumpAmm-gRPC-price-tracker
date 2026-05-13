use borsh::{BorshDeserialize, BorshSerialize};

pub type Pk = [u8; 32];

pub const ANCHOR_EVENT_CPI_DISC: [u8; 8] = [228, 69, 165, 46, 81, 203, 154, 29];

const fn pk_from_b58(src: &[u8]) -> [u8; 32] {
    const ALPHABET: &[u8] =
        b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    let mut out = [0u8; 32];
    let mut i = 0;
    while i < src.len() {
        let c = src[i];
        let mut digit: i32 = -1;
        let mut j = 0;
        while j < ALPHABET.len() {
            if ALPHABET[j] == c {
                digit = j as i32;
                break;
            }
            j += 1;
        }
        if digit < 0 {
            panic!("invalid base58 char in program id literal");
        }
        let mut carry = digit as u32;
        let mut k = out.len();
        while k > 0 {
            k -= 1;
            let v = out[k] as u32 * 58 + carry;
            out[k] = (v & 0xff) as u8;
            carry = v >> 8;
        }
        if carry != 0 {
            panic!("base58 overflow in program id literal");
        }
        i += 1;
    }
    out
}

pub const PUMPFUN_PROGRAM_ID: Pk =
    pk_from_b58(b"6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P");
pub const PUMPSWAP_PROGRAM_ID: Pk =
    pk_from_b58(b"pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA");
pub const METAPLEX_METADATA_PROGRAM_ID: Pk =
    pk_from_b58(b"metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s");

mod ids {
    pub const TRADE_EVENT: [u8; 8] = [189, 219, 127, 211, 78, 230, 97, 238];
    pub const CREATE_EVENT: [u8; 8] = [27, 114, 169, 77, 222, 235, 99, 118];
    pub const COMPLETE_EVENT: [u8; 8] = [95, 114, 97, 156, 212, 46, 152, 8];
    pub const BUY_EVENT: [u8; 8] = [103, 244, 82, 31, 44, 245, 119, 119];
    pub const SELL_EVENT: [u8; 8] = [62, 47, 55, 10, 165, 3, 220, 42];
    pub const CREATE_POOL_EVENT: [u8; 8] = [177, 49, 12, 210, 160, 118, 167, 116];
    pub const POOL_ACCOUNT: [u8; 8] = [241, 154, 109, 4, 17, 177, 109, 188];
    pub const BONDING_CURVE_ACCOUNT: [u8; 8] = [23, 183, 248, 55, 96, 216, 172, 96];
}

// ---------- pump.fun ----------

#[allow(dead_code)]
#[derive(BorshDeserialize, Debug)]
pub struct Shareholder {
    pub address: Pk,
    pub share_bps: u16,
}

#[allow(dead_code)]
#[derive(BorshDeserialize, Debug)]
pub struct TradeEvent {
    pub mint: Pk,
    pub sol_amount: u64,
    pub token_amount: u64,
    pub is_buy: bool,
    pub user: Pk,
    pub timestamp: i64,
    pub virtual_sol_reserves: u64,
    pub virtual_token_reserves: u64,
    pub real_sol_reserves: u64,
    pub real_token_reserves: u64,
    pub fee_recipient: Pk,
    pub fee_basis_points: u64,
    pub fee: u64,
    pub creator: Pk,
    pub creator_fee_basis_points: u64,
    pub creator_fee: u64,
    pub track_volume: bool,
    pub total_unclaimed_tokens: u64,
    pub total_claimed_tokens: u64,
    pub current_sol_volume: u64,
    pub last_update_timestamp: i64,
    pub ix_name: String,
    pub mayhem_mode: bool,
    pub cashback_fee_basis_points: u64,
    pub cashback: u64,
    pub buyback_fee_basis_points: u64,
    pub buyback_fee: u64,
    pub shareholders: Vec<Shareholder>,
    pub quote_mint: Pk,
    pub quote_amount: u64,
    pub virtual_quote_reserves: u64,
    pub real_quote_reserves: u64,
}

#[allow(dead_code)]
#[derive(BorshDeserialize, Debug)]
pub struct CreateEvent {
    pub name: String,
    pub symbol: String,
    pub uri: String,
    pub mint: Pk,
    pub bonding_curve: Pk,
    pub user: Pk,
    pub creator: Pk,
    pub timestamp: i64,
    pub virtual_token_reserves: u64,
    pub virtual_sol_reserves: u64,
    pub real_token_reserves: u64,
    pub token_total_supply: u64,
    pub token_program: Pk,
    pub is_mayhem_mode: bool,
    pub is_cashback_enabled: bool,
    pub quote_mint: Pk,
    pub virtual_quote_reserves: u64,
}

#[allow(dead_code)]
#[derive(BorshDeserialize, BorshSerialize, Debug)]
pub struct CompleteEvent {
    pub user: Pk,
    pub mint: Pk,
    pub bonding_curve: Pk,
    pub timestamp: i64,
    pub quote_mint: Pk,
}

/// Snapshot of a pump.fun BondingCurve account that is tolerant of layout
/// versions. The oldest layout has 41 data bytes (5×u64 + bool, no creator),
/// the legacy layout adds `creator` (73 bytes), and the latest multi-quote
/// layout adds `is_mayhem_mode`, `is_cashback_coin`, and `quote_mint`
/// (115 bytes). Fields that are missing in the on-chain version are `None`.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct BondingCurveSnapshot {
    pub virtual_token_reserves: u64,
    pub virtual_quote_reserves: u64,
    pub real_token_reserves: u64,
    pub real_quote_reserves: u64,
    pub token_total_supply: u64,
    pub complete: bool,
    pub creator: Option<Pk>,
    pub is_mayhem_mode: Option<bool>,
    pub is_cashback_coin: Option<bool>,
    pub quote_mint: Option<Pk>,
    pub raw_len: usize,
}

// ---------- PumpSwap ----------

#[allow(dead_code)]
#[derive(BorshDeserialize, Debug)]
pub struct BuyEvent {
    pub timestamp: i64,
    pub base_amount_out: u64,
    pub max_quote_amount_in: u64,
    pub user_base_token_reserves: u64,
    pub user_quote_token_reserves: u64,
    pub pool_base_token_reserves: u64,
    pub pool_quote_token_reserves: u64,
    pub quote_amount_in: u64,
    pub lp_fee_basis_points: u64,
    pub lp_fee: u64,
    pub protocol_fee_basis_points: u64,
    pub protocol_fee: u64,
    pub quote_amount_in_with_lp_fee: u64,
    pub user_quote_amount_in: u64,
    pub pool: Pk,
    pub user: Pk,
    pub user_base_token_account: Pk,
    pub user_quote_token_account: Pk,
    pub protocol_fee_recipient: Pk,
    pub protocol_fee_recipient_token_account: Pk,
    pub coin_creator: Pk,
    pub coin_creator_fee_basis_points: u64,
    pub coin_creator_fee: u64,
    pub track_volume: bool,
    pub total_unclaimed_tokens: u64,
    pub total_claimed_tokens: u64,
    pub current_sol_volume: u64,
    pub last_update_timestamp: i64,
    pub min_base_amount_out: u64,
    pub ix_name: String,
    pub cashback_fee_basis_points: u64,
    pub cashback: u64,
}

#[allow(dead_code)]
#[derive(BorshDeserialize, Debug)]
pub struct SellEvent {
    pub timestamp: i64,
    pub base_amount_in: u64,
    pub min_quote_amount_out: u64,
    pub user_base_token_reserves: u64,
    pub user_quote_token_reserves: u64,
    pub pool_base_token_reserves: u64,
    pub pool_quote_token_reserves: u64,
    pub quote_amount_out: u64,
    pub lp_fee_basis_points: u64,
    pub lp_fee: u64,
    pub protocol_fee_basis_points: u64,
    pub protocol_fee: u64,
    pub quote_amount_out_without_lp_fee: u64,
    pub user_quote_amount_out: u64,
    pub pool: Pk,
    pub user: Pk,
    pub user_base_token_account: Pk,
    pub user_quote_token_account: Pk,
    pub protocol_fee_recipient: Pk,
    pub protocol_fee_recipient_token_account: Pk,
    pub coin_creator: Pk,
    pub coin_creator_fee_basis_points: u64,
    pub coin_creator_fee: u64,
    pub cashback_fee_basis_points: u64,
    pub cashback: u64,
}

#[allow(dead_code)]
#[derive(BorshDeserialize, BorshSerialize, Debug)]
pub struct CreatePoolEvent {
    pub timestamp: i64,
    pub index: u16,
    pub creator: Pk,
    pub base_mint: Pk,
    pub quote_mint: Pk,
    pub base_mint_decimals: u8,
    pub quote_mint_decimals: u8,
    pub base_amount_in: u64,
    pub quote_amount_in: u64,
    pub pool_base_amount: u64,
    pub pool_quote_amount: u64,
    pub minimum_liquidity: u64,
    pub initial_liquidity: u64,
    pub lp_token_amount_out: u64,
    pub pool_bump: u8,
    pub pool: Pk,
    pub lp_mint: Pk,
    pub user_base_token_account: Pk,
    pub user_quote_token_account: Pk,
    pub coin_creator: Pk,
    pub is_mayhem_mode: bool,
}

#[allow(dead_code)]
#[derive(BorshDeserialize, Debug)]
pub struct PoolAccount {
    pub pool_bump: u8,
    pub index: u16,
    pub creator: Pk,
    pub base_mint: Pk,
    pub quote_mint: Pk,
    pub lp_mint: Pk,
    pub pool_base_token_account: Pk,
    pub pool_quote_token_account: Pk,
    pub lp_supply: u64,
    pub coin_creator: Pk,
    pub is_mayhem_mode: bool,
    pub is_cashback_coin: bool,
}

#[derive(Debug)]
pub enum DecodedEvent {
    PumpTrade(TradeEvent),
    PumpCreate(CreateEvent),
    PumpComplete(CompleteEvent),
    AmmBuy(BuyEvent),
    AmmSell(SellEvent),
    AmmCreatePool(CreatePoolEvent),
}

pub fn try_decode_event(program_id: &Pk, data: &[u8]) -> Option<DecodedEvent> {
    if data.len() < 16 {
        return None;
    }
    if data[0..8] != ANCHOR_EVENT_CPI_DISC {
        return None;
    }
    let disc: [u8; 8] = data[8..16].try_into().ok()?;
    let body = &data[16..];

    if program_id == &PUMPFUN_PROGRAM_ID {
        match disc {
            ids::TRADE_EVENT => deserialize_lenient::<TradeEvent>(body).map(DecodedEvent::PumpTrade),
            ids::CREATE_EVENT => deserialize_lenient::<CreateEvent>(body).map(DecodedEvent::PumpCreate),
            ids::COMPLETE_EVENT => deserialize_lenient::<CompleteEvent>(body).map(DecodedEvent::PumpComplete),
            _ => None,
        }
    } else if program_id == &PUMPSWAP_PROGRAM_ID {
        match disc {
            ids::BUY_EVENT => deserialize_lenient::<BuyEvent>(body).map(DecodedEvent::AmmBuy),
            ids::SELL_EVENT => deserialize_lenient::<SellEvent>(body).map(DecodedEvent::AmmSell),
            ids::CREATE_POOL_EVENT => {
                deserialize_lenient::<CreatePoolEvent>(body).map(DecodedEvent::AmmCreatePool)
            }
            _ => None,
        }
    } else {
        None
    }
}

#[derive(Debug)]
pub enum PoolDecodeError {
    WrongDiscriminator { seen: [u8; 8] },
    TooShort { len: usize },
    Borsh(borsh::io::Error),
}

pub fn try_decode_pool_account(data: &[u8]) -> Option<PoolAccount> {
    decode_pool_account(data).ok()
}

pub fn decode_pool_account(data: &[u8]) -> Result<PoolAccount, PoolDecodeError> {
    if data.len() < 8 {
        return Err(PoolDecodeError::TooShort { len: data.len() });
    }
    let mut disc = [0u8; 8];
    disc.copy_from_slice(&data[0..8]);
    if disc != ids::POOL_ACCOUNT {
        return Err(PoolDecodeError::WrongDiscriminator { seen: disc });
    }
    let mut slice = &data[8..];
    PoolAccount::deserialize(&mut slice).map_err(PoolDecodeError::Borsh)
}

/// Deserializes via cursor so trailing bytes (e.g. Anchor reserved padding,
/// future appended fields) don't cause failure.
fn deserialize_lenient<T: BorshDeserialize>(body: &[u8]) -> Option<T> {
    let mut slice = body;
    T::deserialize(&mut slice).ok()
}

pub fn try_decode_bonding_curve_account(data: &[u8]) -> Option<BondingCurveSnapshot> {
    if data.len() < 8 + 41 || data[0..8] != ids::BONDING_CURVE_ACCOUNT {
        return None;
    }
    let raw_len = data.len();
    let mut cur = 8;

    let virtual_token_reserves = read_u64(data, &mut cur)?;
    let virtual_quote_reserves = read_u64(data, &mut cur)?;
    let real_token_reserves = read_u64(data, &mut cur)?;
    let real_quote_reserves = read_u64(data, &mut cur)?;
    let token_total_supply = read_u64(data, &mut cur)?;
    let complete = read_bool(data, &mut cur)?;

    let mut creator = None;
    let mut is_mayhem_mode = None;
    let mut is_cashback_coin = None;
    let mut quote_mint = None;

    if data.len() >= cur + 32 {
        creator = Some(read_pubkey(data, &mut cur)?);
        if data.len() >= cur + 2 + 32 {
            is_mayhem_mode = Some(read_bool(data, &mut cur)?);
            is_cashback_coin = Some(read_bool(data, &mut cur)?);
            quote_mint = Some(read_pubkey(data, &mut cur)?);
        }
    }

    Some(BondingCurveSnapshot {
        virtual_token_reserves,
        virtual_quote_reserves,
        real_token_reserves,
        real_quote_reserves,
        token_total_supply,
        complete,
        creator,
        is_mayhem_mode,
        is_cashback_coin,
        quote_mint,
        raw_len,
    })
}

fn read_u64(data: &[u8], cur: &mut usize) -> Option<u64> {
    if data.len() < *cur + 8 {
        return None;
    }
    let v = u64::from_le_bytes(data[*cur..*cur + 8].try_into().ok()?);
    *cur += 8;
    Some(v)
}

fn read_bool(data: &[u8], cur: &mut usize) -> Option<bool> {
    if data.len() < *cur + 1 {
        return None;
    }
    let v = data[*cur] != 0;
    *cur += 1;
    Some(v)
}

fn read_pubkey(data: &[u8], cur: &mut usize) -> Option<Pk> {
    if data.len() < *cur + 32 {
        return None;
    }
    let mut k = [0u8; 32];
    k.copy_from_slice(&data[*cur..*cur + 32]);
    *cur += 32;
    Some(k)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn program_ids_round_trip() {
        let pump = bs58::encode(PUMPFUN_PROGRAM_ID).into_string();
        assert_eq!(pump, "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P");
        let amm = bs58::encode(PUMPSWAP_PROGRAM_ID).into_string();
        assert_eq!(amm, "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA");
        let meta = bs58::encode(METAPLEX_METADATA_PROGRAM_ID).into_string();
        assert_eq!(meta, "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s");
    }

    #[test]
    fn complete_event_round_trip() {
        let original = CompleteEvent {
            user: [1u8; 32],
            mint: [2u8; 32],
            bonding_curve: [3u8; 32],
            timestamp: 1_700_000_000,
            quote_mint: [4u8; 32],
        };

        let mut payload = Vec::new();
        payload.extend_from_slice(&ANCHOR_EVENT_CPI_DISC);
        payload.extend_from_slice(&ids::COMPLETE_EVENT);
        payload.extend_from_slice(&borsh::to_vec(&original).unwrap());

        let decoded = try_decode_event(&PUMPFUN_PROGRAM_ID, &payload).expect("decode");
        match decoded {
            DecodedEvent::PumpComplete(ev) => {
                assert_eq!(ev.user, original.user);
                assert_eq!(ev.mint, original.mint);
                assert_eq!(ev.bonding_curve, original.bonding_curve);
                assert_eq!(ev.timestamp, original.timestamp);
                assert_eq!(ev.quote_mint, original.quote_mint);
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn create_pool_event_round_trip() {
        let original = CreatePoolEvent {
            timestamp: 42,
            index: 7,
            creator: [9u8; 32],
            base_mint: [10u8; 32],
            quote_mint: [11u8; 32],
            base_mint_decimals: 6,
            quote_mint_decimals: 9,
            base_amount_in: 1_000_000,
            quote_amount_in: 2_000_000_000,
            pool_base_amount: 3,
            pool_quote_amount: 4,
            minimum_liquidity: 5,
            initial_liquidity: 6,
            lp_token_amount_out: 7,
            pool_bump: 255,
            pool: [12u8; 32],
            lp_mint: [13u8; 32],
            user_base_token_account: [14u8; 32],
            user_quote_token_account: [15u8; 32],
            coin_creator: [16u8; 32],
            is_mayhem_mode: false,
        };

        let mut payload = Vec::new();
        payload.extend_from_slice(&ANCHOR_EVENT_CPI_DISC);
        payload.extend_from_slice(&ids::CREATE_POOL_EVENT);
        payload.extend_from_slice(&borsh::to_vec(&original).unwrap());

        let decoded = try_decode_event(&PUMPSWAP_PROGRAM_ID, &payload).expect("decode");
        match decoded {
            DecodedEvent::AmmCreatePool(ev) => {
                assert_eq!(ev.base_mint, original.base_mint);
                assert_eq!(ev.quote_mint, original.quote_mint);
                assert_eq!(ev.base_mint_decimals, 6);
                assert_eq!(ev.quote_mint_decimals, 9);
                assert_eq!(ev.pool, original.pool);
                assert_eq!(ev.index, 7);
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn rejects_non_anchor_data() {
        let mut bogus = vec![0xAA; 16];
        bogus.extend_from_slice(&[0; 64]);
        assert!(try_decode_event(&PUMPFUN_PROGRAM_ID, &bogus).is_none());
    }

    #[test]
    fn pool_account_tolerates_trailing_padding() {
        // Real on-chain Pool accounts are 301 bytes — 8 disc + 237 modeled
        // fields + 56 bytes of zero padding. Borsh's strict try_from_slice
        // rejects trailing bytes; our deserialize-based decoder must accept
        // them.
        let mut data = vec![0u8; 301];
        data[0..8].copy_from_slice(&ids::POOL_ACCOUNT);
        data[8] = 255; // pool_bump
        data[9..11].copy_from_slice(&7u16.to_le_bytes()); // index
        // Leave creator/mints/etc. as zeros — borsh accepts that.
        // lp_supply at offset 8 + 1 + 2 + 32*6 = 203
        data[203..211].copy_from_slice(&1_234_567u64.to_le_bytes());

        let pool = try_decode_pool_account(&data).expect("must decode despite trailing padding");
        assert_eq!(pool.pool_bump, 255);
        assert_eq!(pool.index, 7);
        assert_eq!(pool.lp_supply, 1_234_567);
    }
}
