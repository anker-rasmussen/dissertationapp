//! Business logic for auction operations.
//!
//! These functions drive the full create-listing and place-bid flows,
//! shared by the GUI binary and the headless test binary.

use crate::error::{MarketError, MarketResult};
use crate::shared_state::SharedAppState;
use crate::traits::{SystemTimeProvider, TimeProvider};
use crate::{
    encrypt_content, generate_key, validate_bid_amount, Bid, BidOperations, BidRecord, BidStorage,
    CatalogEntry, DHTOperations, DhtStore, Listing, ListingOperations, PublicListing,
};
use tracing::{debug, info, warn};
use veilid_core::RecordKey;

/// Result of creating a listing.
pub struct CreateListingResult {
    pub key: String,
    pub title: String,
}

/// Create and publish a new auction listing.
/// The seller automatically bids at the reserve price.
pub async fn create_and_publish_listing(
    state: &SharedAppState,
    dht: &DHTOperations,
    title: &str,
    content: &str,
    reserve_price_str: &str,
    duration_str: &str,
) -> MarketResult<CreateListingResult> {
    // Parse inputs
    let reserve_price: u64 = reserve_price_str.parse().map_err(|e| {
        MarketError::Validation(format!("Invalid reserve price '{reserve_price_str}': {e}"))
    })?;
    let duration: u64 = duration_str
        .parse()
        .map_err(|e| MarketError::Validation(format!("Invalid duration '{duration_str}': {e}")))?;
    // Validate before any DHT writes so a bad reserve leaves no orphan record.
    validate_bid_amount("reserve price", reserve_price)?;

    // Generate encryption key and encrypt content
    let key = generate_key();
    let (ciphertext, nonce) = encrypt_content(content, &key)?;
    let key_hex = hex::encode(key);

    // Create DHT record
    let record = dht.create_record().await?;

    // Get seller's public key
    let node_state = state.get_node_state();
    let seller_str = node_state
        .node_ids
        .first()
        .ok_or_else(|| MarketError::InvalidState("No node ID available".into()))?;
    let seller = veilid_core::PublicKey::try_from(seller_str.as_str())?;

    // Build listing
    let listing = Listing::builder()
        .key(record.key.clone())
        .seller(seller.clone())
        .title(title)
        .encrypted_content(ciphertext, nonce, key_hex)
        .reserve_price(reserve_price)
        .auction_duration(duration)
        .build()?;

    // Publish to DHT
    let listing_ops = ListingOperations::new(dht.clone());
    listing_ops.update_listing(&record, &listing).await?;

    // Register with auction coordinator and per-seller catalog
    if let Some(coordinator) = state.coordinator() {
        // Store decryption key locally so the seller can send it to the winner later.
        // The DHT only stores PublicListing (no decryption key).
        coordinator
            .store_decryption_key(&record.key, listing.decryption_key.clone())
            .await;

        // Ensure the master registry exists (creates on first listing)
        let _ = coordinator
            .ensure_master_registry()
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to ensure master registry: {e}")))?;

        // Ensure seller has a catalog, add listing, and register, all under one lock
        // to prevent interleaving from concurrent tasks.
        let catalog_key = {
            let signing_hex = coordinator.signing_pubkey_hex();
            let mut ops = coordinator.registry_ops().lock().await;

            let catalog_key = ops
                .get_or_create_seller_catalog(&seller.to_string())
                .await
                .map_err(|e| MarketError::Dht(format!("Failed to create seller catalog: {e}")))?;

            ops.add_listing_to_catalog(CatalogEntry {
                listing_key: record.key.to_string(),
                title: title.to_string(),
                reserve_price,
                auction_end: listing.auction_end,
            })
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to add listing to catalog: {e}")))?;

            if let Err(e) = ops
                .register_seller(&seller.to_string(), &catalog_key.to_string(), &signing_hex)
                .await
            {
                tracing::warn!("Failed to register seller in master registry: {}", e);
            }
            drop(ops);

            catalog_key
        };

        // Broadcast registry key AFTER DHT writes complete, so peers can read
        // the populated registry immediately upon learning the key
        if let Err(e) = coordinator.broadcast_registry_announcement().await {
            tracing::warn!("Failed to broadcast registry announcement: {}", e);
        }

        // Also broadcast seller registration for real-time peer notification
        if let Err(e) = coordinator
            .broadcast_seller_registration(&catalog_key)
            .await
        {
            tracing::warn!("Failed to broadcast seller registration: {}", e);
        }

        // Register owned listing with coordinator (for bid tracking / MPC)
        if let Err(e) = coordinator.register_owned_listing(record.clone()).await {
            tracing::warn!("Failed to register owned listing with coordinator: {}", e);
        }
    }

    // Automatically place seller's bid at the reserve price
    let listing_key_str = record.key.to_string();
    info!(
        "Placing seller's reserve bid at {} for listing {}",
        reserve_price, listing_key_str
    );
    submit_bid(state, dht, &listing_key_str, reserve_price)
        .await
        .map_err(|e| MarketError::Dht(format!("Failed to place seller's reserve bid: {e}")))?;
    info!("Seller's reserve bid placed successfully");

    Ok(CreateListingResult {
        key: listing_key_str,
        title: title.to_string(),
    })
}

/// Fetch a listing from DHT by key string.
pub async fn fetch_listing(dht: &DHTOperations, key_str: &str) -> MarketResult<PublicListing> {
    let key = RecordKey::try_from(key_str)?;
    let listing_ops = ListingOperations::new(dht.clone());

    match listing_ops.get_listing(&key).await? {
        Some(listing) => Ok(listing),
        None => Err(MarketError::NotFound("Listing not found".into())),
    }
}

/// Refuse a bid once the listing's deadline has passed (`now >= auction_end`).
fn ensure_bidding_open(listing: &PublicListing, now: u64) -> MarketResult<()> {
    if listing.has_ended_at(now) {
        return Err(MarketError::Validation(format!(
            "Auction for listing {} closed at {} (now {now}); bid refused",
            listing.key, listing.auction_end
        )));
    }
    Ok(())
}

/// How long `submit_bid` waits for a freshly created listing to become readable.
const LISTING_FETCH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

/// Fetch a listing for bidding, retrying while it is not yet visible.
///
/// A listing announced moments ago may not be readable from this node yet
/// (`KeyNotFound` from the open's network inspect, or no value), so treat
/// both as "not yet" until `LISTING_FETCH_TIMEOUT`.
async fn fetch_listing_for_bid(
    dht: &DHTOperations,
    key: &RecordKey,
) -> MarketResult<PublicListing> {
    let listing_ops = ListingOperations::new(dht.clone());
    let start = std::time::Instant::now();
    loop {
        let err = match listing_ops.get_listing(key).await {
            Ok(Some(listing)) => return Ok(listing),
            Ok(None) => MarketError::NotFound(format!("Listing {key} has no value yet")),
            Err(e) => e,
        };
        if start.elapsed() >= LISTING_FETCH_TIMEOUT {
            return Err(err);
        }
        debug!("Listing {key} not readable yet, retrying: {err}");
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}

/// Submit a bid on a listing.
pub async fn submit_bid(
    state: &SharedAppState,
    dht: &DHTOperations,
    listing_key: &str,
    amount: u64,
) -> MarketResult<String> {
    validate_bid_amount("bid amount", amount)?;

    // Get bidder's public key
    let node_state = state.get_node_state();
    let bidder_str = node_state
        .node_ids
        .first()
        .ok_or_else(|| MarketError::InvalidState("No node ID available".into()))?;
    let bidder = veilid_core::PublicKey::try_from(bidder_str.as_str())?;

    let listing_record_key = RecordKey::try_from(listing_key)?;

    // One bid per node per listing: a second bid would overwrite the local
    // value/nonce while peers and the DHT registry keep the first BidRecord,
    // breaking commitment verification. Fail fast before any DHT work.
    if state
        .bid_storage
        .get_bid_key(&listing_record_key)
        .await
        .is_some()
    {
        return Err(BidStorage::already_bid_error(&listing_record_key));
    }

    // Resolve the listing before creating anything: a bid on a listing we
    // cannot read would never be watched for its deadline, and failing after
    // the bid record is published leaves an orphan that a retry duplicates.
    let listing = fetch_listing_for_bid(dht, &listing_record_key).await?;

    // Refuse bids once the auction deadline has passed.
    ensure_bidding_open(&listing, SystemTimeProvider.now_unix())?;

    // Create the bid with commitment
    let bid = Bid::new(listing_record_key.clone(), bidder.clone(), amount);

    info!(
        "Created bid: amount={}, commitment={:?}",
        amount,
        hex::encode(&bid.commitment[..8])
    );

    let nonce = bid
        .reveal_nonce
        .ok_or_else(|| MarketError::InvalidState("Bid has no reveal nonce".into()))?;

    // Create BidRecord and publish to DHT
    let bid_ops = BidOperations::new(dht.clone());
    let timestamp = crate::config::now_unix();
    let signing_pubkey = state
        .coordinator()
        .map_or([0u8; 32], |c| c.signing_pubkey_bytes());
    let mut bid_record = BidRecord {
        listing_key: listing_record_key.clone(),
        bidder: bidder.clone(),
        commitment: bid.commitment,
        timestamp,
        // Filled in by publish_bid with the new record's key before its
        // single write. (Writing a placeholder first and the real key in a
        // second write let peers read the stale first version for seconds
        // and reject the announcement as a bid key mismatch.)
        bid_key: listing_record_key.clone(),
        signing_pubkey,
    };
    let bid_record_own = bid_ops.publish_bid(bid_record.clone()).await?;
    bid_record.bid_key = bid_record_own.key.clone();

    // Atomically commit value/nonce + bid_key + owner keypair locally in one
    // write (refuses a concurrent second bid that raced past the early check
    // above). The owner keypair lets us write MPC route blobs to this bid
    // record's subkey 1 during DHT-backed route exchange.
    state
        .bid_storage
        .commit_bid(
            &listing_record_key,
            amount,
            nonce,
            &bid_record.bid_key,
            bid_record_own.owner.clone(),
        )
        .await?;
    debug!("Committed bid value, key and owner locally for MPC coordination");

    // Broadcast bid announcement
    if let Some(coordinator) = state.coordinator() {
        coordinator
            .register_local_bid(
                &listing_record_key,
                bidder.clone(),
                bid_record.bid_key.clone(),
            )
            .await;
        match coordinator
            .broadcast_bid_announcement(&listing_record_key, &bid_record.bid_key)
            .await
        {
            Ok(()) => debug!("Broadcasted bid announcement to peers"),
            Err(e) => warn!("Failed to broadcast bid announcement: {}", e),
        }

        if let Err(e) = coordinator
            .add_own_bid_to_registry(
                &listing_record_key,
                bidder.clone(),
                bid_record.bid_key.clone(),
                bid_record.timestamp,
            )
            .await
        {
            tracing::warn!("Failed to add own bid to DHT registry: {}", e);
        }
    }

    // Watch listing for deadline
    if let Some(coordinator) = state.coordinator() {
        coordinator.watch_listing(listing).await;
    }

    Ok(format!(
        "Bid of {} submitted! Commitment: {}... (Will execute MPC automatically at deadline)",
        amount,
        hex::encode(&bid.commitment[..8])
    ))
}

/// Fetch all listings via two-hop discovery (master registry → seller catalogs).
///
/// Returns an empty list if the coordinator is unavailable or the registry key
/// has not been received yet (no `RegistryAnnouncement` from a peer).
pub async fn fetch_registry_listings(
    state: &SharedAppState,
) -> MarketResult<Vec<(String, String)>> {
    let Some(coordinator) = state.coordinator() else {
        return Ok(Vec::new());
    };

    let listings = coordinator.fetch_all_listings().await?;
    Ok(listings.into_iter().map(|e| (e.key, e.title)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::{make_test_public_key, make_test_record_key, MockTime};

    fn listing_ending_at_4600() -> PublicListing {
        Listing::builder_with_time(MockTime::new(1000))
            .key(make_test_record_key(1))
            .seller(make_test_public_key(2))
            .title("Deadline")
            .encrypted_content(vec![1], [0u8; 12], "k".to_string())
            .reserve_price(10)
            .auction_duration(3600)
            .build()
            .unwrap()
            .to_public()
    }

    #[test]
    fn test_ensure_bidding_open_before_deadline() {
        let listing = listing_ending_at_4600();
        let time = MockTime::new(4599);
        assert!(ensure_bidding_open(&listing, time.now_unix()).is_ok());
    }

    #[test]
    fn test_ensure_bidding_open_rejects_at_and_after_deadline() {
        let listing = listing_ending_at_4600();
        for now in [4600, 4601, 9999] {
            let time = MockTime::new(now);
            assert!(matches!(
                ensure_bidding_open(&listing, time.now_unix()),
                Err(MarketError::Validation(_))
            ));
        }
    }
}
