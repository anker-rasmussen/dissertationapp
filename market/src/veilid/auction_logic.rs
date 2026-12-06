//! Testable auction coordination logic.
//!
//! This module extracts the business logic from AuctionCoordinator
//! into generic, testable components.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};
use veilid_core::{PublicKey, RecordKey};

use crate::config::subkeys;
use crate::error::MarketResult;
use crate::marketplace::{BidIndex, PublicListing};
use crate::traits::{DhtStore, TimeProvider};
use crate::veilid::bid_announcement::{BidAnnouncementRegistry, BidAnnouncementTracker};
use crate::veilid::bid_ops::BidOperations;
use crate::veilid::bid_storage::BidStorage;

/// Testable auction coordination logic.
///
/// This struct contains the business logic for auction coordination,
/// abstracted over the DHT and time dependencies. Transport and MPC
/// execution are handled by the `AuctionCoordinator` layer.
pub struct AuctionLogic<D, C>
where
    D: DhtStore,
    C: TimeProvider,
{
    dht: D,
    time: C,
    my_node_id: PublicKey,
    bid_storage: BidStorage,
    /// Listings we're monitoring
    watched_listings: Arc<Mutex<HashMap<RecordKey, PublicListing>>>,
    /// Collected bid announcements (deduped per listing)
    bid_announcements: BidAnnouncementTracker,
    /// Received decryption keys for won auctions: Map<listing_key, decryption_key_hex>
    decryption_keys: Arc<Mutex<HashMap<RecordKey, String>>>,
}

impl<D, C> AuctionLogic<D, C>
where
    D: DhtStore,
    C: TimeProvider,
{
    /// Create a new auction logic instance.
    pub fn new(dht: D, time: C, my_node_id: PublicKey, bid_storage: BidStorage) -> Self {
        Self {
            dht,
            time,
            my_node_id,
            bid_storage,
            watched_listings: Arc::new(Mutex::new(HashMap::new())),
            bid_announcements: BidAnnouncementTracker::new(),
            decryption_keys: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Watch a listing for deadline.
    pub async fn watch_listing(&self, listing: PublicListing) {
        let mut watched = self.watched_listings.lock().await;
        info!(
            "Now watching listing '{}' for auction deadline",
            listing.title
        );
        watched.insert(listing.key.clone(), listing);
    }

    /// Get all watched listings that have reached their deadline.
    pub async fn get_expired_listings(&self) -> Vec<(RecordKey, PublicListing)> {
        let now = self.time.now_unix();
        let watched = self.watched_listings.lock().await;
        watched
            .iter()
            .filter(|(_, listing)| listing.time_remaining_at(now) == 0)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// Whether a bid announcement for a watched listing arrives too late to
    /// count: `now >= auction_end + BID_ANNOUNCEMENT_GRACE_SECS`.
    /// Returns `false` for listings this node is not watching.
    pub async fn is_bid_announcement_too_late(&self, listing_key: &RecordKey) -> bool {
        let watched = self.watched_listings.lock().await;
        let Some(auction_end) = watched.get(listing_key).map(|l| l.auction_end) else {
            return false;
        };
        drop(watched);
        self.time.now_unix()
            >= auction_end.saturating_add(crate::config::BID_ANNOUNCEMENT_GRACE_SECS)
    }

    /// Remove a listing from the watch list.
    pub async fn unwatch_listing(&self, key: &RecordKey) {
        let mut watched = self.watched_listings.lock().await;
        watched.remove(key);
    }

    /// Register a bid announcement locally.
    pub async fn register_bid_announcement(
        &self,
        listing_key: &RecordKey,
        bidder: PublicKey,
        bid_record_key: RecordKey,
    ) {
        if self
            .bid_announcements
            .register(listing_key, bidder, bid_record_key)
            .await
        {
            let count = self.bid_announcements.count(listing_key).await;
            debug!("Registered bid announcement, total: {}", count);
        }
    }

    /// Get the number of bids for a listing from local announcements.
    pub async fn get_local_bid_count(&self, listing_key: &RecordKey) -> usize {
        self.bid_announcements.count(listing_key).await
    }

    /// Get the full bid announcement list for a listing.
    pub async fn get_bid_announcements(
        &self,
        listing_key: &RecordKey,
    ) -> Option<Vec<(PublicKey, RecordKey)>> {
        self.bid_announcements.get(listing_key).await
    }

    /// Store a received decryption key.
    pub async fn store_decryption_key(&self, listing_key: &RecordKey, key: String) {
        self.decryption_keys
            .lock()
            .await
            .insert(listing_key.clone(), key);
        debug!("Stored decryption key for listing {}", listing_key);
    }

    /// Get a stored decryption key.
    pub async fn get_decryption_key(&self, listing_key: &RecordKey) -> Option<String> {
        let keys = self.decryption_keys.lock().await;
        keys.get(listing_key).cloned()
    }

    /// Discover bids from DHT registry.
    pub async fn discover_bids(&self, listing_key: &RecordKey) -> MarketResult<BidIndex> {
        info!("Discovering bids from DHT bid registry");

        let mut bid_index = BidIndex::new(listing_key.clone());
        let bid_ops = BidOperations::new(self.dht.clone());

        // Read bid registry from DHT subkey
        let registry_data = self
            .dht
            .get_subkey(listing_key, subkeys::BID_ANNOUNCEMENTS)
            .await?;

        let bidder_list: Vec<(PublicKey, RecordKey, u64)> = if let Some(data) = registry_data {
            let registry = BidAnnouncementRegistry::from_bytes(&data)?;
            info!(
                "Found {} bidders in DHT bid registry",
                registry.announcements.len()
            );
            registry.announcements
        } else {
            info!("No DHT bid registry found, using local announcements");
            match self.bid_announcements.get(listing_key).await {
                Some(list) => list
                    .iter()
                    .map(|(bidder, bid_key)| (bidder.clone(), bid_key.clone(), 0))
                    .collect(),
                None => Vec::new(),
            }
        };

        // Fetch each bidder's BidRecord
        let total_count = bidder_list.len();
        let mut fetch_failures = 0usize;
        for (bidder, bid_record_key, _) in &bidder_list {
            match bid_ops.fetch_bid(bid_record_key).await {
                Ok(Some(bid_record))
                    if bid_record.bidder != *bidder || !bid_record.is_signer_bound() =>
                {
                    warn!(
                        "Skipping bid record at {} not bound to bidder {}",
                        bid_record_key, bidder
                    );
                }
                Ok(Some(bid_record)) => {
                    debug!("Fetched bid record for bidder {}", bidder);
                    bid_index.add_bid(bid_record);
                }
                Ok(None) => {
                    warn!(
                        "No bid record found for bidder {} at {}",
                        bidder, bid_record_key
                    );
                    fetch_failures += 1;
                }
                Err(e) => {
                    warn!("Failed to fetch bid for {}: {}", bidder, e);
                    fetch_failures += 1;
                }
            }
        }

        if fetch_failures > 0 {
            warn!("discover_bids: {fetch_failures}/{total_count} bids failed to fetch");
        }

        debug!("Built BidIndex with {} bids", bid_index.bids.len());
        Ok(bid_index)
    }

    /// Determine party ID from bid index.
    pub fn get_my_party_id(&self, bid_index: &BidIndex, seller: &PublicKey) -> Option<usize> {
        let sorted = bid_index.sorted_bidders(seller);
        sorted.iter().position(|b| b == &self.my_node_id)
    }

    /// Check if we have a bid for a listing.
    pub async fn has_bid(&self, listing_key: &RecordKey) -> bool {
        self.bid_storage.has_bid(listing_key).await
    }

    /// Get our bid value.
    pub async fn get_my_bid(&self, listing_key: &RecordKey) -> Option<(u64, [u8; 32])> {
        self.bid_storage.get_bid(listing_key).await
    }

    /// Process a bid announcement message.
    pub async fn process_bid_announcement(
        &self,
        listing_key: RecordKey,
        bidder: PublicKey,
        bid_record_key: RecordKey,
        _: u64,
    ) -> MarketResult<()> {
        info!(
            "Processing bid announcement for listing {} from {}",
            listing_key, bidder
        );
        self.register_bid_announcement(&listing_key, bidder, bid_record_key)
            .await;
        Ok(())
    }

    /// Process a decryption hash transfer message.
    pub async fn process_decryption_transfer(
        &self,
        listing_key: RecordKey,
        winner: PublicKey,
        decryption_hash: String,
    ) -> MarketResult<()> {
        if winner == self.my_node_id {
            info!("I am the winner! Received decryption key");
            self.store_decryption_key(&listing_key, decryption_hash)
                .await;
        } else {
            debug!("Decryption transfer not for me, ignoring");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::marketplace::{BidRecord, Listing};
    use crate::mocks::{make_test_public_key, make_test_record_key, MockDht, MockTime};

    fn create_test_logic() -> AuctionLogic<MockDht, MockTime> {
        let dht = MockDht::new();
        let time = MockTime::new(1000);
        let my_node_id = make_test_public_key(1);
        let bid_storage = BidStorage::new();

        AuctionLogic::new(dht, time, my_node_id, bid_storage)
    }

    fn make_test_listing(time: &MockTime) -> Listing {
        Listing::builder_with_time(time.clone())
            .key(make_test_record_key(1))
            .seller(make_test_public_key(2))
            .title("Test Auction")
            .encrypted_content(vec![1, 2, 3], [0u8; 12], "abc123".to_string())
            .reserve_price(100)
            .auction_duration(3600)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_watch_listing() {
        let logic = create_test_logic();
        let time = MockTime::new(1000);
        let listing = make_test_listing(&time);

        logic.watch_listing(listing.to_public()).await;

        let expired = logic.get_expired_listings().await;
        assert!(expired.is_empty()); // Not expired yet
    }

    #[tokio::test]
    async fn test_register_bid_announcement() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);
        let bidder = make_test_public_key(5);
        let bid_key = make_test_record_key(10);

        logic
            .register_bid_announcement(&listing_key, bidder.clone(), bid_key.clone())
            .await;

        assert_eq!(logic.get_local_bid_count(&listing_key).await, 1);
    }

    #[tokio::test]
    async fn test_register_duplicate_bid_announcement() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);
        let bidder = make_test_public_key(5);
        let bid_key = make_test_record_key(10);

        logic
            .register_bid_announcement(&listing_key, bidder.clone(), bid_key.clone())
            .await;
        logic
            .register_bid_announcement(&listing_key, bidder.clone(), bid_key.clone())
            .await;

        // Should not count duplicates
        assert_eq!(logic.get_local_bid_count(&listing_key).await, 1);
    }

    #[tokio::test]
    async fn test_multiple_bidders() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);

        for i in 1..=3 {
            let bidder = make_test_public_key(i);
            let bid_key = make_test_record_key(u64::from(i) * 10);
            logic
                .register_bid_announcement(&listing_key, bidder, bid_key)
                .await;
        }

        assert_eq!(logic.get_local_bid_count(&listing_key).await, 3);
    }

    #[tokio::test]
    async fn test_store_and_get_decryption_key() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);

        assert!(logic.get_decryption_key(&listing_key).await.is_none());

        logic
            .store_decryption_key(&listing_key, "secret123".to_string())
            .await;

        assert_eq!(
            logic.get_decryption_key(&listing_key).await,
            Some("secret123".to_string())
        );
    }

    #[tokio::test]
    async fn test_process_decryption_transfer_for_me() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);
        let my_id = make_test_public_key(1); // Same as logic's my_node_id

        logic
            .process_decryption_transfer(listing_key.clone(), my_id, "key123".to_string())
            .await
            .unwrap();

        assert_eq!(
            logic.get_decryption_key(&listing_key).await,
            Some("key123".to_string())
        );
    }

    #[tokio::test]
    async fn test_process_decryption_transfer_not_for_me() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);
        let other_id = make_test_public_key(99); // Different from logic's my_node_id

        logic
            .process_decryption_transfer(listing_key.clone(), other_id, "key123".to_string())
            .await
            .unwrap();

        // Should not store since we're not the winner
        assert!(logic.get_decryption_key(&listing_key).await.is_none());
    }

    #[tokio::test]
    async fn test_get_my_party_id() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);

        let mut index = BidIndex::new(listing_key.clone());

        // Add bids including our node
        let my_bid = BidRecord {
            listing_key: listing_key.clone(),
            bidder: make_test_public_key(1), // Our node
            commitment: [1u8; 32],
            timestamp: 1000,
            bid_key: make_test_record_key(10),
            signing_pubkey: [1u8; 32],
        };
        let other_bid = BidRecord {
            listing_key,
            bidder: make_test_public_key(2),
            commitment: [2u8; 32],
            timestamp: 1000,
            bid_key: make_test_record_key(20),
            signing_pubkey: [2u8; 32],
        };

        index.bids.push(my_bid);
        index.bids.push(other_bid);

        let seller = make_test_public_key(1); // Our node is seller
        let party_id = logic.get_my_party_id(&index, &seller);
        assert!(party_id.is_some());
        // Party ID should be in range [0, 2)
        assert!(party_id.unwrap() < 2);
    }

    #[tokio::test]
    async fn test_get_my_party_id_not_participating() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);

        let mut index = BidIndex::new(listing_key.clone());

        // Only other bidders, not us
        let other_bid = BidRecord {
            listing_key,
            bidder: make_test_public_key(99),
            commitment: [99u8; 32],
            timestamp: 1000,
            bid_key: make_test_record_key(990),
            signing_pubkey: [99u8; 32],
        };
        index.bids.push(other_bid);

        let seller = make_test_public_key(99); // Other node is seller
        let party_id = logic.get_my_party_id(&index, &seller);
        assert!(party_id.is_none());
    }

    #[tokio::test]
    async fn test_unwatch_listing() {
        let logic = create_test_logic();
        let time = MockTime::new(1000);
        let listing = make_test_listing(&time);
        let key = listing.key.clone();

        logic.watch_listing(listing.to_public()).await;
        logic.unwatch_listing(&key).await;

        // Listing should be removed
        let expired = logic.get_expired_listings().await;
        assert!(expired.is_empty());
    }

    #[tokio::test]
    async fn test_has_bid() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);

        assert!(!logic.has_bid(&listing_key).await);

        // Store a bid
        logic
            .bid_storage
            .store_bid(&listing_key, 100, [0u8; 32])
            .await;

        assert!(logic.has_bid(&listing_key).await);
    }

    #[tokio::test]
    async fn test_get_my_bid() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);
        let nonce = [42u8; 32];

        logic.bid_storage.store_bid(&listing_key, 500, nonce).await;

        let (value, retrieved_nonce) = logic.get_my_bid(&listing_key).await.unwrap();
        assert_eq!(value, 500);
        assert_eq!(retrieved_nonce, nonce);
    }

    #[tokio::test]
    async fn test_bid_announcement_too_late() {
        let time = MockTime::new(1000);
        let logic = AuctionLogic::new(
            MockDht::new(),
            time.clone(),
            make_test_public_key(1),
            BidStorage::new(),
        );
        let listing = make_test_listing(&time); // ends at 4600
        let key = listing.key.clone();

        // Unknown listing: never reported late.
        time.set(100_000);
        assert!(!logic.is_bid_announcement_too_late(&key).await);

        logic.watch_listing(listing.to_public()).await;
        let grace = crate::config::BID_ANNOUNCEMENT_GRACE_SECS;
        for (now, late) in [
            (4599, false),
            (4600, false), // in-flight announcements still count during grace
            (4600 + grace - 1, false),
            (4600 + grace, true),
            (100_000, true),
        ] {
            time.set(now);
            assert_eq!(
                logic.is_bid_announcement_too_late(&key).await,
                late,
                "now={now}"
            );
        }
    }

    #[tokio::test]
    async fn test_expired_listing_detection() {
        let dht = MockDht::new();
        let time = MockTime::new(1000);
        let my_node_id = make_test_public_key(1);
        let bid_storage = BidStorage::new();

        let logic = AuctionLogic::new(dht, time.clone(), my_node_id, bid_storage);

        // Create a listing that ends at time 4600 (1000 + 3600)
        let listing = make_test_listing(&time);
        let listing_key = listing.key.clone();
        logic.watch_listing(listing.to_public()).await;

        // At time 1000, the listing is not expired
        let expired = logic.get_expired_listings().await;
        assert!(expired.is_empty());

        // Advance time past the deadline
        time.set(5000);

        // Now the listing should be expired
        let expired = logic.get_expired_listings().await;
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].0, listing_key);
    }

    #[tokio::test]
    async fn test_discover_bids_from_local_announcements() {
        let dht = MockDht::new();
        let time = MockTime::new(1000);
        let my_node_id = make_test_public_key(1);
        let bid_storage = BidStorage::new();

        let logic = AuctionLogic::new(dht, time, my_node_id, bid_storage);

        let listing_key = make_test_record_key(1);

        // Register some local announcements
        logic
            .register_bid_announcement(
                &listing_key,
                make_test_public_key(2),
                make_test_record_key(20),
            )
            .await;
        logic
            .register_bid_announcement(
                &listing_key,
                make_test_public_key(3),
                make_test_record_key(30),
            )
            .await;

        // Discover bids (should find from local announcements)
        // (but won't find actual bid records since they're not in DHT)
        let bid_index = logic.discover_bids(&listing_key).await.unwrap();

        // The bids won't be in the index because the bid records aren't in the DHT
        // but the function should not fail
        assert!(bid_index.bids.is_empty());
    }

    #[tokio::test]
    async fn test_process_bid_announcement() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);
        let bidder = make_test_public_key(5);
        let bid_key = make_test_record_key(50);

        logic
            .process_bid_announcement(listing_key.clone(), bidder, bid_key, 1000)
            .await
            .unwrap();

        assert_eq!(logic.get_local_bid_count(&listing_key).await, 1);
    }

    #[tokio::test]
    async fn test_register_bid_announcement_for_unwatched_listing() {
        let logic = create_test_logic();
        // Register a bid for a listing we never watched
        let unwatched_key = make_test_record_key(999);
        let bidder = make_test_public_key(5);
        let bid_key = make_test_record_key(50);

        logic
            .register_bid_announcement(&unwatched_key, bidder, bid_key)
            .await;

        // Bid should still be tracked (announcements are independent of watching)
        assert_eq!(logic.get_local_bid_count(&unwatched_key).await, 1);
    }

    #[tokio::test]
    async fn test_watch_listing_already_expired() {
        let dht = MockDht::new();
        let time = MockTime::new(10000); // Current time far past any deadline
        let my_node_id = make_test_public_key(1);
        let bid_storage = BidStorage::new();

        let logic = AuctionLogic::new(dht, time.clone(), my_node_id, bid_storage);

        // Create a listing that was created at time=100 with 1s duration (expired at 101)
        let early_time = MockTime::new(100);
        let listing = Listing::builder_with_time(early_time)
            .key(make_test_record_key(1))
            .seller(make_test_public_key(2))
            .title("Already Expired")
            .encrypted_content(vec![1, 2, 3], [0u8; 12], "abc123".to_string())
            .reserve_price(100)
            .auction_duration(1)
            .build()
            .unwrap();

        logic.watch_listing(listing.to_public()).await;

        // Should immediately appear as expired since current time (10000) > deadline (101)
        let expired = logic.get_expired_listings().await;
        assert_eq!(expired.len(), 1);
    }

    #[tokio::test]
    async fn test_get_expired_listings_none_expired() {
        let dht = MockDht::new();
        let time = MockTime::new(1000);
        let my_node_id = make_test_public_key(1);
        let bid_storage = BidStorage::new();

        let logic = AuctionLogic::new(dht, time.clone(), my_node_id, bid_storage);

        // Add two listings, both with long durations
        let listing1 = Listing::builder_with_time(time.clone())
            .key(make_test_record_key(1))
            .seller(make_test_public_key(2))
            .title("Item A")
            .encrypted_content(vec![1], [0u8; 12], "a".to_string())
            .reserve_price(100)
            .auction_duration(7200)
            .build()
            .unwrap();
        let listing2 = Listing::builder_with_time(time.clone())
            .key(make_test_record_key(2))
            .seller(make_test_public_key(3))
            .title("Item B")
            .encrypted_content(vec![2], [0u8; 12], "b".to_string())
            .reserve_price(200)
            .auction_duration(7200)
            .build()
            .unwrap();

        logic.watch_listing(listing1.to_public()).await;
        logic.watch_listing(listing2.to_public()).await;

        let expired = logic.get_expired_listings().await;
        assert!(expired.is_empty());
    }

    #[tokio::test]
    async fn test_get_expired_listings_mixed() {
        let dht = MockDht::new();
        let time = MockTime::new(1000);
        let my_node_id = make_test_public_key(1);
        let bid_storage = BidStorage::new();

        let logic = AuctionLogic::new(dht, time.clone(), my_node_id, bid_storage);

        // Short auction: expires at 1000 + 60 = 1060
        let short = Listing::builder_with_time(time.clone())
            .key(make_test_record_key(1))
            .seller(make_test_public_key(2))
            .title("Short Auction")
            .encrypted_content(vec![1], [0u8; 12], "a".to_string())
            .reserve_price(100)
            .auction_duration(60)
            .build()
            .unwrap();

        // Long auction: expires at 1000 + 7200 = 8200
        let long = Listing::builder_with_time(time.clone())
            .key(make_test_record_key(2))
            .seller(make_test_public_key(3))
            .title("Long Auction")
            .encrypted_content(vec![2], [0u8; 12], "b".to_string())
            .reserve_price(200)
            .auction_duration(7200)
            .build()
            .unwrap();

        logic.watch_listing(short.to_public()).await;
        logic.watch_listing(long.to_public()).await;

        // Advance past short deadline but before long deadline
        time.set(2000);

        let expired = logic.get_expired_listings().await;
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].1.title, "Short Auction");
    }

    #[tokio::test]
    async fn test_multiple_listings_independent_bids() {
        let logic = create_test_logic();
        let listing_a = make_test_record_key(1);
        let listing_b = make_test_record_key(2);

        // Register bids for listing A
        logic
            .register_bid_announcement(
                &listing_a,
                make_test_public_key(10),
                make_test_record_key(100),
            )
            .await;
        logic
            .register_bid_announcement(
                &listing_a,
                make_test_public_key(11),
                make_test_record_key(110),
            )
            .await;

        // Register bids for listing B
        logic
            .register_bid_announcement(
                &listing_b,
                make_test_public_key(20),
                make_test_record_key(200),
            )
            .await;

        // Bids should be independent
        assert_eq!(logic.get_local_bid_count(&listing_a).await, 2);
        assert_eq!(logic.get_local_bid_count(&listing_b).await, 1);
    }

    #[tokio::test]
    async fn test_store_decryption_key_overwrite() {
        let logic = create_test_logic();
        let listing_key = make_test_record_key(1);

        logic
            .store_decryption_key(&listing_key, "first_key".to_string())
            .await;
        assert_eq!(
            logic.get_decryption_key(&listing_key).await,
            Some("first_key".to_string())
        );

        logic
            .store_decryption_key(&listing_key, "second_key".to_string())
            .await;
        assert_eq!(
            logic.get_decryption_key(&listing_key).await,
            Some("second_key".to_string())
        );
    }
}
