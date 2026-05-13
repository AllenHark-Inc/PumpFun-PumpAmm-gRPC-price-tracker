use std::collections::{HashMap, HashSet};
use std::time::Instant;

use anyhow::Result;
use indexmap::IndexMap;
use tokio::sync::{mpsc, watch};
use tracing::{trace, warn};

use crate::config::TrackerCfg;
use crate::decode::{
    BuyEvent, CompleteEvent, CreateEvent, CreatePoolEvent, DecodedEvent, Pk, SellEvent, TradeEvent,
};
use crate::rpc::{LookupReq, LookupResp, MintInfo, PoolInfo};
use crate::status::{self, SharedStatus};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    BondingCurve,
    AmmPool,
    Migrated,
}

#[derive(Debug, Clone)]
pub struct TokenRow {
    pub mint: Pk,
    pub symbol: Option<String>,
    pub source: Source,
    pub price: f64,
    pub quote_mint: Pk,
    pub quote_symbol: Option<String>,
    pub base_decimals: u8,
    pub quote_decimals: u8,
    pub last_event_ts: i64,
    pub last_seen_local: Instant,
    pub last_is_buy: Option<bool>,
    pub bonding_curve_complete: bool,
}

struct State {
    cfg: TrackerCfg,
    rows: HashMap<Pk, TokenRow>,
    recency: IndexMap<Pk, ()>,
    pool_index: HashMap<Pk, PoolInfo>,
    mint_meta: HashMap<Pk, MintInfo>,
    pending_mint_lookups: HashSet<Pk>,
    pending_pool_lookups: HashSet<Pk>,
    lookup_tx: mpsc::Sender<LookupReq>,
    snapshot_tx: watch::Sender<Vec<TokenRow>>,
    status: SharedStatus,
}

pub async fn run(
    cfg: TrackerCfg,
    mut event_rx: mpsc::Receiver<DecodedEvent>,
    lookup_tx: mpsc::Sender<LookupReq>,
    mut lookup_rx: mpsc::Receiver<LookupResp>,
    snapshot_tx: watch::Sender<Vec<TokenRow>>,
    status: SharedStatus,
) -> Result<()> {
    let mut state = State {
        cfg,
        rows: HashMap::new(),
        recency: IndexMap::new(),
        pool_index: HashMap::new(),
        mint_meta: HashMap::new(),
        pending_mint_lookups: HashSet::new(),
        pending_pool_lookups: HashSet::new(),
        lookup_tx,
        snapshot_tx,
        status,
    };

    // Seed common quote mints so trades against SOL/USDC don't sit decimal-less.
    state.mint_meta.insert(
        bs58_pk("So11111111111111111111111111111111111111112"),
        MintInfo { decimals: 9, symbol: Some("SOL".into()) },
    );
    state.mint_meta.insert(
        bs58_pk("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"),
        MintInfo { decimals: 6, symbol: Some("USDC".into()) },
    );
    state.mint_meta.insert(
        bs58_pk("Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"),
        MintInfo { decimals: 6, symbol: Some("USDT".into()) },
    );

    loop {
        tokio::select! {
            biased;
            ev = event_rx.recv() => {
                match ev {
                    Some(ev) => state.apply_event(ev).await,
                    None => break,
                }
            }
            resp = lookup_rx.recv() => {
                match resp {
                    Some(resp) => state.apply_lookup(resp).await,
                    None => break,
                }
            }
        }
    }
    Ok(())
}

fn bs58_pk(s: &str) -> Pk {
    let mut out = [0u8; 32];
    let v = bs58::decode(s).into_vec().expect("valid base58");
    assert_eq!(v.len(), 32);
    out.copy_from_slice(&v);
    out
}

impl State {
    async fn apply_event(&mut self, ev: DecodedEvent) {
        status::record_event(&self.status);
        match ev {
            DecodedEvent::PumpTrade(e) => self.on_pump_trade(e).await,
            DecodedEvent::PumpCreate(e) => self.on_pump_create(e).await,
            DecodedEvent::PumpComplete(e) => self.on_pump_complete(e).await,
            DecodedEvent::AmmBuy(e) => self.on_amm_buy(e).await,
            DecodedEvent::AmmSell(e) => self.on_amm_sell(e).await,
            DecodedEvent::AmmCreatePool(e) => self.on_amm_create_pool(e).await,
        }
        self.publish_snapshot();
    }

    async fn on_pump_trade(&mut self, e: TradeEvent) {
        let (bd, b_sym) = self.lookup_or_request_mint(&e.mint, Some(6)).await;
        let (qd, q_sym) = self.lookup_or_request_mint(&e.quote_mint, Some(9)).await;
        let price = compute_price(e.virtual_quote_reserves, e.virtual_token_reserves, qd, bd);
        let prev_complete = self.rows.get(&e.mint).map(|r| r.bonding_curve_complete).unwrap_or(false);
        let row = TokenRow {
            mint: e.mint,
            symbol: b_sym.or_else(|| self.rows.get(&e.mint).and_then(|r| r.symbol.clone())),
            source: if prev_complete { Source::Migrated } else { Source::BondingCurve },
            price,
            quote_mint: e.quote_mint,
            quote_symbol: q_sym,
            base_decimals: bd,
            quote_decimals: qd,
            last_event_ts: e.timestamp,
            last_seen_local: Instant::now(),
            last_is_buy: Some(e.is_buy),
            bonding_curve_complete: prev_complete,
        };
        self.upsert(row);
    }

    async fn on_pump_create(&mut self, e: CreateEvent) {
        // pump.fun mints are 6-decimal SPL tokens. Seed cache so the first trade can
        // skip the RPC roundtrip.
        self.mint_meta
            .entry(e.mint)
            .or_insert_with(|| MintInfo { decimals: 6, symbol: Some(e.symbol.clone()) });
        let (_qd, q_sym) = self.lookup_or_request_mint(&e.quote_mint, Some(9)).await;
        let qd = self.mint_meta.get(&e.quote_mint).map(|m| m.decimals).unwrap_or(9);
        let price = compute_price(e.virtual_quote_reserves, e.virtual_token_reserves, qd, 6);
        let row = TokenRow {
            mint: e.mint,
            symbol: Some(e.symbol),
            source: Source::BondingCurve,
            price,
            quote_mint: e.quote_mint,
            quote_symbol: q_sym,
            base_decimals: 6,
            quote_decimals: qd,
            last_event_ts: e.timestamp,
            last_seen_local: Instant::now(),
            last_is_buy: None,
            bonding_curve_complete: false,
        };
        self.upsert(row);
    }

    async fn on_pump_complete(&mut self, e: CompleteEvent) {
        if let Some(row) = self.rows.get_mut(&e.mint) {
            row.bonding_curve_complete = true;
            row.source = Source::Migrated;
            row.last_event_ts = e.timestamp;
            row.last_seen_local = Instant::now();
            move_to_front(&mut self.recency, &e.mint);
        }
    }

    async fn on_amm_buy(&mut self, e: BuyEvent) {
        if let Some(info) = self.pool_index.get(&e.pool).cloned() {
            let price = compute_price(
                e.pool_quote_token_reserves,
                e.pool_base_token_reserves,
                info.quote_decimals,
                info.base_decimals,
            );
            let row = self.row_from_pool(&info, price, e.timestamp, Some(true));
            self.upsert(row);
        } else {
            self.request_pool_if_new(&e.pool).await;
            trace!(?e.pool, "deferring AmmBuy — pool not yet resolved");
        }
    }

    async fn on_amm_sell(&mut self, e: SellEvent) {
        if let Some(info) = self.pool_index.get(&e.pool).cloned() {
            let price = compute_price(
                e.pool_quote_token_reserves,
                e.pool_base_token_reserves,
                info.quote_decimals,
                info.base_decimals,
            );
            let row = self.row_from_pool(&info, price, e.timestamp, Some(false));
            self.upsert(row);
        } else {
            self.request_pool_if_new(&e.pool).await;
            trace!(?e.pool, "deferring AmmSell — pool not yet resolved");
        }
    }

    async fn on_amm_create_pool(&mut self, e: CreatePoolEvent) {
        // Seed decimals cache from the event payload.
        self.mint_meta.entry(e.base_mint).or_insert_with(|| MintInfo {
            decimals: e.base_mint_decimals,
            symbol: None,
        });
        self.mint_meta.entry(e.quote_mint).or_insert_with(|| MintInfo {
            decimals: e.quote_mint_decimals,
            symbol: None,
        });
        let info = PoolInfo {
            base_mint: e.base_mint,
            quote_mint: e.quote_mint,
            base_decimals: e.base_mint_decimals,
            quote_decimals: e.quote_mint_decimals,
            base_symbol: self.mint_meta.get(&e.base_mint).and_then(|m| m.symbol.clone()),
            quote_symbol: self.mint_meta.get(&e.quote_mint).and_then(|m| m.symbol.clone()),
        };
        self.pool_index.insert(e.pool, info);
        // Fire-and-forget symbol/decimals refinement for non-cached mints.
        let _ = self.lookup_or_request_mint(&e.base_mint, Some(e.base_mint_decimals)).await;
        let _ = self.lookup_or_request_mint(&e.quote_mint, Some(e.quote_mint_decimals)).await;
    }

    fn row_from_pool(
        &self,
        info: &PoolInfo,
        price: f64,
        ts: i64,
        is_buy: Option<bool>,
    ) -> TokenRow {
        let existing = self.rows.get(&info.base_mint);
        let prev_complete = existing.map(|r| r.bonding_curve_complete).unwrap_or(false);
        TokenRow {
            mint: info.base_mint,
            symbol: info.base_symbol.clone().or_else(|| existing.and_then(|r| r.symbol.clone())),
            source: Source::AmmPool,
            price,
            quote_mint: info.quote_mint,
            quote_symbol: info.quote_symbol.clone(),
            base_decimals: info.base_decimals,
            quote_decimals: info.quote_decimals,
            last_event_ts: ts,
            last_seen_local: Instant::now(),
            last_is_buy: is_buy,
            bonding_curve_complete: prev_complete,
        }
    }

    fn upsert(&mut self, row: TokenRow) {
        let mint = row.mint;
        self.rows.insert(mint, row);
        move_to_front(&mut self.recency, &mint);
        while self.recency.len() > self.cfg.lru_capacity {
            if let Some((evicted, _)) = self.recency.shift_remove_index(self.recency.len() - 1) {
                self.rows.remove(&evicted);
            }
        }
    }

    async fn lookup_or_request_mint(
        &mut self,
        mint: &Pk,
        default_decimals: Option<u8>,
    ) -> (u8, Option<String>) {
        if let Some(info) = self.mint_meta.get(mint) {
            return (info.decimals, info.symbol.clone());
        }
        if !self.pending_mint_lookups.contains(mint) {
            self.pending_mint_lookups.insert(*mint);
            if let Err(err) = self.lookup_tx.try_send(LookupReq::Mint(*mint)) {
                warn!(%err, "lookup channel full, mint lookup dropped");
                self.pending_mint_lookups.remove(mint);
            }
        }
        (default_decimals.unwrap_or(6), None)
    }

    async fn request_pool_if_new(&mut self, pool: &Pk) {
        if self.pool_index.contains_key(pool) || self.pending_pool_lookups.contains(pool) {
            return;
        }
        self.pending_pool_lookups.insert(*pool);
        if let Err(err) = self.lookup_tx.try_send(LookupReq::Pool(*pool)) {
            warn!(%err, "lookup channel full, pool lookup dropped");
            self.pending_pool_lookups.remove(pool);
        }
    }

    async fn apply_lookup(&mut self, resp: LookupResp) {
        match resp {
            LookupResp::Mint(mint, info) => {
                self.pending_mint_lookups.remove(&mint);
                self.mint_meta.insert(mint, info.clone());
                let mut dirty = false;
                for row in self.rows.values_mut() {
                    if row.mint == mint {
                        row.base_decimals = info.decimals;
                        if row.symbol.is_none() {
                            row.symbol = info.symbol.clone();
                        }
                        dirty = true;
                    }
                    if row.quote_mint == mint {
                        row.quote_decimals = info.decimals;
                        if row.quote_symbol.is_none() {
                            row.quote_symbol = info.symbol.clone();
                        }
                        dirty = true;
                    }
                }
                if dirty {
                    self.publish_snapshot();
                }
            }
            LookupResp::Pool(pool, maybe_info) => {
                self.pending_pool_lookups.remove(&pool);
                if let Some(info) = maybe_info {
                    self.pool_index.insert(pool, info);
                }
            }
        }
    }

    fn publish_snapshot(&self) {
        let mut snapshot: Vec<TokenRow> = self
            .recency
            .keys()
            .rev()
            .filter_map(|mint| self.rows.get(mint).cloned())
            .take(self.cfg.lru_capacity)
            .collect();
        snapshot.sort_by(|a, b| b.last_seen_local.cmp(&a.last_seen_local));
        let _ = self.snapshot_tx.send(snapshot);
    }
}

fn move_to_front(recency: &mut IndexMap<Pk, ()>, mint: &Pk) {
    recency.shift_remove(mint);
    recency.insert(*mint, ());
}

fn compute_price(quote_reserves: u64, base_reserves: u64, qd: u8, bd: u8) -> f64 {
    if base_reserves == 0 {
        return 0.0;
    }
    let q = quote_reserves as f64 / 10f64.powi(qd as i32);
    let b = base_reserves as f64 / 10f64.powi(bd as i32);
    if b == 0.0 { 0.0 } else { q / b }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::{BuyEvent, CreatePoolEvent, TradeEvent};
    use crate::status;

    #[test]
    fn price_math_sol_quote_six_decimal_base() {
        // 30 SOL / 1B tokens with 6-decimal base, 9-decimal quote
        let vqr = 30 * 1_000_000_000u64;
        let vtr = 1_000_000_000 * 1_000_000u64;
        let price = compute_price(vqr, vtr, 9, 6);
        assert!((price - 0.00000003).abs() < 1e-12, "got {price}");
    }

    #[test]
    fn price_zero_when_no_base() {
        assert_eq!(compute_price(1_000, 0, 9, 6), 0.0);
    }

    /// End-to-end smoke test of the main TUI's tracking pipeline.
    /// Spawns `tracker::run`, feeds it a synthetic pump.fun TradeEvent via
    /// the real event channel, then asserts the published snapshot has the
    /// expected mint + price. This is what the main TUI binary depends on.
    #[tokio::test]
    async fn tracker_publishes_pumpfun_trade_to_snapshot() {
        let cfg = TrackerCfg { lru_capacity: 10 };
        let (event_tx, event_rx) = mpsc::channel(16);
        let (lookup_tx, mut lookup_rx) = mpsc::channel(16);
        let (_lookup_resp_tx, lookup_resp_rx) = mpsc::channel::<LookupResp>(16);
        let (snap_tx, mut snap_rx) = watch::channel(Vec::<TokenRow>::new());
        let status = status::new_shared();

        // Drain lookup requests so the tracker doesn't backpressure.
        tokio::spawn(async move { while lookup_rx.recv().await.is_some() {} });

        let handle = tokio::spawn(run(cfg, event_rx, lookup_tx, lookup_resp_rx, snap_tx, status));

        // Construct a TradeEvent on a synthetic mint quoted in SOL.
        // 30 SOL virtual quote / 1B base tokens (6 decimals) → 3e-8 SOL/token.
        let mint = [9u8; 32];
        let trade = TradeEvent {
            mint,
            sol_amount: 1_000_000,
            token_amount: 1_000_000_000,
            is_buy: true,
            user: [1u8; 32],
            timestamp: 1_700_000_000,
            virtual_sol_reserves: 30_000_000_000,
            virtual_token_reserves: 1_000_000_000_000_000,
            real_sol_reserves: 25_000_000_000,
            real_token_reserves: 900_000_000_000_000,
            fee_recipient: [0u8; 32],
            fee_basis_points: 100,
            fee: 10_000,
            creator: [2u8; 32],
            creator_fee_basis_points: 0,
            creator_fee: 0,
            track_volume: false,
            total_unclaimed_tokens: 0,
            total_claimed_tokens: 0,
            current_sol_volume: 0,
            last_update_timestamp: 1_700_000_000,
            ix_name: "buy".into(),
            mayhem_mode: false,
            cashback_fee_basis_points: 0,
            cashback: 0,
            buyback_fee_basis_points: 0,
            buyback_fee: 0,
            shareholders: vec![],
            quote_mint: bs58_pk("So11111111111111111111111111111111111111112"),
            quote_amount: 1_000_000,
            virtual_quote_reserves: 30_000_000_000,
            real_quote_reserves: 25_000_000_000,
        };
        event_tx.send(DecodedEvent::PumpTrade(trade)).await.unwrap();

        // Wait for the tracker to publish.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        let row = loop {
            if tokio::time::Instant::now() >= deadline {
                panic!("tracker did not publish a snapshot");
            }
            tokio::time::timeout(std::time::Duration::from_millis(100), snap_rx.changed())
                .await
                .ok();
            let rows = snap_rx.borrow().clone();
            if let Some(row) = rows.into_iter().find(|r| r.mint == mint) {
                break row;
            }
        };

        assert!(matches!(row.source, Source::BondingCurve));
        assert_eq!(row.quote_decimals, 9, "quote=SOL should resolve to 9 decimals via seed cache");
        assert_eq!(row.base_decimals, 6, "pump.fun base mints default to 6");
        assert!(
            (row.price - 3e-8).abs() < 1e-15,
            "expected 3e-8 SOL/token, got {}",
            row.price
        );
        assert_eq!(row.last_is_buy, Some(true));

        // Drop sender → tracker exits.
        drop(event_tx);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(1), handle).await;
    }

    /// Same shape, but for PumpSwap: CreatePoolEvent seeds the pool index,
    /// then BuyEvent produces a row keyed by the pool's base mint.
    #[tokio::test]
    async fn tracker_publishes_amm_buy_after_create_pool() {
        let cfg = TrackerCfg { lru_capacity: 10 };
        let (event_tx, event_rx) = mpsc::channel(16);
        let (lookup_tx, mut lookup_rx) = mpsc::channel(16);
        let (_lookup_resp_tx, lookup_resp_rx) = mpsc::channel::<LookupResp>(16);
        let (snap_tx, mut snap_rx) = watch::channel(Vec::<TokenRow>::new());
        let status = status::new_shared();

        tokio::spawn(async move { while lookup_rx.recv().await.is_some() {} });

        let handle = tokio::spawn(run(cfg, event_rx, lookup_tx, lookup_resp_rx, snap_tx, status));

        let pool = [11u8; 32];
        let base_mint = [22u8; 32];
        let quote_mint = bs58_pk("So11111111111111111111111111111111111111112");

        // Seed the pool index with a CreatePoolEvent.
        let create = CreatePoolEvent {
            timestamp: 1_700_000_000,
            index: 0,
            creator: [33u8; 32],
            base_mint,
            quote_mint,
            base_mint_decimals: 6,
            quote_mint_decimals: 9,
            base_amount_in: 0,
            quote_amount_in: 0,
            pool_base_amount: 0,
            pool_quote_amount: 0,
            minimum_liquidity: 0,
            initial_liquidity: 0,
            lp_token_amount_out: 0,
            pool_bump: 255,
            pool,
            lp_mint: [44u8; 32],
            user_base_token_account: [55u8; 32],
            user_quote_token_account: [66u8; 32],
            coin_creator: [77u8; 32],
            is_mayhem_mode: false,
        };
        event_tx.send(DecodedEvent::AmmCreatePool(create)).await.unwrap();

        // Now a BuyEvent on that pool: 50 SOL / 1B tokens (6 decimals) → 5e-8 SOL/token.
        let buy = BuyEvent {
            timestamp: 1_700_000_001,
            base_amount_out: 10_000_000,
            max_quote_amount_in: 500_000_000,
            user_base_token_reserves: 0,
            user_quote_token_reserves: 0,
            pool_base_token_reserves: 1_000_000_000_000_000,
            pool_quote_token_reserves: 50_000_000_000,
            quote_amount_in: 500_000_000,
            lp_fee_basis_points: 25,
            lp_fee: 12_500,
            protocol_fee_basis_points: 5,
            protocol_fee: 2_500,
            quote_amount_in_with_lp_fee: 0,
            user_quote_amount_in: 500_000_000,
            pool,
            user: [88u8; 32],
            user_base_token_account: [99u8; 32],
            user_quote_token_account: [0xAAu8; 32],
            protocol_fee_recipient: [0xBBu8; 32],
            protocol_fee_recipient_token_account: [0xCCu8; 32],
            coin_creator: [77u8; 32],
            coin_creator_fee_basis_points: 0,
            coin_creator_fee: 0,
            track_volume: false,
            total_unclaimed_tokens: 0,
            total_claimed_tokens: 0,
            current_sol_volume: 0,
            last_update_timestamp: 1_700_000_001,
            min_base_amount_out: 0,
            ix_name: "buy".into(),
            cashback_fee_basis_points: 0,
            cashback: 0,
        };
        event_tx.send(DecodedEvent::AmmBuy(buy)).await.unwrap();

        // Wait for snapshot to contain the base mint row.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        let row = loop {
            if tokio::time::Instant::now() >= deadline {
                panic!("tracker did not publish AMM snapshot");
            }
            tokio::time::timeout(std::time::Duration::from_millis(100), snap_rx.changed())
                .await
                .ok();
            let rows = snap_rx.borrow().clone();
            if let Some(row) = rows.into_iter().find(|r| r.mint == base_mint) {
                break row;
            }
        };

        assert!(matches!(row.source, Source::AmmPool));
        assert_eq!(row.base_decimals, 6);
        assert_eq!(row.quote_decimals, 9);
        assert!(
            (row.price - 5e-8).abs() < 1e-15,
            "expected 5e-8 SOL/token, got {}",
            row.price
        );
        assert_eq!(row.last_is_buy, Some(true));

        drop(event_tx);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(1), handle).await;
    }
}
