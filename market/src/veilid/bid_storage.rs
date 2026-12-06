use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use veilid_core::{KeyPair, RecordKey};

use crate::error::{MarketError, MarketResult};

/// Per-listing bid data: optional (value, nonce), optional DHT record key,
/// and optional owner keypair for writing to the bid DHT record later.
/// The value/nonce are `None` until the actual bid is placed via `store_bid()`.
#[derive(Clone)]
struct BidEntry {
    value: Option<(u64, [u8; 32])>,
    bid_key: Option<RecordKey>,
    /// Owner keypair for the bid DHT record, retained so we can write
    /// MPC route blobs to subkey 1 during MPC route exchange.
    owner_keypair: Option<KeyPair>,
}

type BidMap = Arc<RwLock<HashMap<RecordKey, BidEntry>>>;

/// Stores bid values locally so we can reveal them during MPC
/// This is kept in memory; in production it should be encrypted on disk
#[derive(Clone)]
pub struct BidStorage {
    bids: BidMap,
}

impl BidStorage {
    pub fn new() -> Self {
        Self {
            bids: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Store a bid value for later reveal
    pub async fn store_bid(&self, listing_key: &RecordKey, value: u64, nonce: [u8; 32]) {
        self.bids
            .write()
            .await
            .entry(listing_key.clone())
            .or_insert_with(|| BidEntry {
                value: None,
                bid_key: None,
                owner_keypair: None,
            })
            .value = Some((value, nonce));
    }

    /// Error returned when a second bid is attempted on the same listing.
    pub fn already_bid_error(listing_key: &RecordKey) -> MarketError {
        MarketError::Validation(format!(
            "A bid has already been placed on listing {listing_key}; re-bidding is not supported"
        ))
    }

    /// Atomically record a placed bid's value/nonce and DHT bid record key.
    ///
    /// Refuses with a `Validation` error if a bid key is already committed
    /// for this listing: overwriting the local value/nonce would no longer
    /// match the first `BidRecord` commitment that peers and the seller's
    /// registry keep (both dedup by bidder), breaking verification.
    pub async fn commit_bid(
        &self,
        listing_key: &RecordKey,
        value: u64,
        nonce: [u8; 32],
        bid_key: &RecordKey,
    ) -> MarketResult<()> {
        let mut bids = self.bids.write().await;
        let entry = bids.entry(listing_key.clone()).or_insert_with(|| BidEntry {
            value: None,
            bid_key: None,
            owner_keypair: None,
        });
        if entry.bid_key.is_some() {
            return Err(Self::already_bid_error(listing_key));
        }
        entry.value = Some((value, nonce));
        entry.bid_key = Some(bid_key.clone());
        drop(bids);
        Ok(())
    }

    /// Store the bid record key for later coordination
    pub async fn store_bid_key(&self, listing_key: &RecordKey, bid_key: &RecordKey) {
        self.bids
            .write()
            .await
            .entry(listing_key.clone())
            .or_insert_with(|| BidEntry {
                value: None,
                bid_key: None,
                owner_keypair: None,
            })
            .bid_key = Some(bid_key.clone());
    }

    /// Retrieve a bid value for MPC execution.
    /// Returns `None` if only the bid key has been stored (no actual value yet).
    pub async fn get_bid(&self, listing_key: &RecordKey) -> Option<(u64, [u8; 32])> {
        let bids = self.bids.read().await;
        bids.get(listing_key).and_then(|e| e.value)
    }

    /// Retrieve the bid record key
    pub async fn get_bid_key(&self, listing_key: &RecordKey) -> Option<RecordKey> {
        let bids = self.bids.read().await;
        bids.get(listing_key).and_then(|e| e.bid_key.clone())
    }

    /// Store the owner keypair for a bid DHT record.
    ///
    /// Retained so we can write MPC route blobs to the bid record's subkey 1
    /// during DHT-backed MPC route exchange.
    pub async fn store_bid_owner(&self, listing_key: &RecordKey, keypair: KeyPair) {
        self.bids
            .write()
            .await
            .entry(listing_key.clone())
            .or_insert_with(|| BidEntry {
                value: None,
                bid_key: None,
                owner_keypair: None,
            })
            .owner_keypair = Some(keypair);
    }

    /// Retrieve the stored owner keypair for a bid DHT record.
    pub async fn get_bid_owner(&self, listing_key: &RecordKey) -> Option<KeyPair> {
        let bids = self.bids.read().await;
        bids.get(listing_key).and_then(|e| e.owner_keypair.clone())
    }

    /// Check if we have a bid value for this listing.
    /// Returns `false` if only the bid key has been stored.
    pub async fn has_bid(&self, listing_key: &RecordKey) -> bool {
        let bids = self.bids.read().await;
        bids.get(listing_key).is_some_and(|e| e.value.is_some())
    }
}

impl Default for BidStorage {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::mocks::make_test_record_key;

    #[tokio::test]
    async fn test_store_and_get_bid() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(1);
        let bid_value = 1000u64;
        let nonce = [42u8; 32];

        storage.store_bid(&listing_key, bid_value, nonce).await;

        let result = storage.get_bid(&listing_key).await;
        assert_eq!(result, Some((bid_value, nonce)));
    }

    #[tokio::test]
    async fn test_commit_bid_refuses_second_bid() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(10);
        let first_key = make_test_record_key(11);
        storage
            .commit_bid(&listing_key, 100, [1u8; 32], &first_key)
            .await
            .unwrap();

        let second = storage
            .commit_bid(&listing_key, 200, [2u8; 32], &make_test_record_key(12))
            .await;
        assert!(matches!(second, Err(MarketError::Validation(_))));

        // First bid's value, nonce and key are preserved for verification.
        assert_eq!(storage.get_bid(&listing_key).await, Some((100, [1u8; 32])));
        assert_eq!(storage.get_bid_key(&listing_key).await, Some(first_key));
    }

    #[tokio::test]
    async fn test_commit_bid_independent_per_listing() {
        let storage = BidStorage::new();
        for i in 20..23 {
            storage
                .commit_bid(
                    &make_test_record_key(i),
                    i,
                    [0u8; 32],
                    &make_test_record_key(i + 100),
                )
                .await
                .unwrap();
        }
        assert_eq!(
            storage.get_bid(&make_test_record_key(21)).await,
            Some((21, [0u8; 32]))
        );
    }

    #[tokio::test]
    async fn test_has_bid_true() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(2);
        let bid_value = 2000u64;
        let nonce = [99u8; 32];

        storage.store_bid(&listing_key, bid_value, nonce).await;

        assert!(storage.has_bid(&listing_key).await);
    }

    #[tokio::test]
    async fn test_has_bid_false() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(3);

        assert!(!storage.has_bid(&listing_key).await);
    }

    #[tokio::test]
    async fn test_overwrite_bid() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(4);
        let first_value = 500u64;
        let first_nonce = [1u8; 32];
        let second_value = 1500u64;
        let second_nonce = [2u8; 32];

        storage
            .store_bid(&listing_key, first_value, first_nonce)
            .await;
        storage
            .store_bid(&listing_key, second_value, second_nonce)
            .await;

        let result = storage.get_bid(&listing_key).await;
        assert_eq!(result, Some((second_value, second_nonce)));
    }

    #[tokio::test]
    async fn test_store_key_and_get() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(5);
        let bid_key = make_test_record_key(100);

        storage.store_bid_key(&listing_key, &bid_key).await;

        let result = storage.get_bid_key(&listing_key).await;
        assert_eq!(result, Some(bid_key));
    }

    #[tokio::test]
    async fn test_get_nonexistent() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(6);

        let result = storage.get_bid(&listing_key).await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_store_key_only_has_bid_false() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(7);
        let bid_key = make_test_record_key(101);

        // Store only the bid key, not the bid value
        storage.store_bid_key(&listing_key, &bid_key).await;

        // has_bid should return false since we only have the key
        assert!(!storage.has_bid(&listing_key).await);
        // But get_bid_key should work
        assert_eq!(storage.get_bid_key(&listing_key).await, Some(bid_key));
    }

    #[tokio::test]
    async fn test_store_both_bid_and_key() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(8);
        let bid_value = 3000u64;
        let nonce = [77u8; 32];
        let bid_key = make_test_record_key(102);

        // Store both bid and key
        storage.store_bid(&listing_key, bid_value, nonce).await;
        storage.store_bid_key(&listing_key, &bid_key).await;

        // Both should be retrievable
        assert_eq!(
            storage.get_bid(&listing_key).await,
            Some((bid_value, nonce))
        );
        assert_eq!(storage.get_bid_key(&listing_key).await, Some(bid_key));
        assert!(storage.has_bid(&listing_key).await);
    }

    #[tokio::test]
    async fn test_get_bid_key_nonexistent() {
        let storage = BidStorage::new();
        let listing_key = make_test_record_key(9);

        let result = storage.get_bid_key(&listing_key).await;
        assert_eq!(result, None);
    }
}
