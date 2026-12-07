//! Local store for this node's bid secrets.
//!
//! The bid value, reveal nonce and bid-record owner keypair never leave this
//! node until the MPC reveal, so losing them on restart would leave a bidder
//! unable to reveal or to write its bid record's subkey 1. Entries are cached
//! in memory and, once [`BidStorage::attach_table_store`] has run, written
//! through to the Veilid `TableStore` (table [`BID_TABLE_NAME`]) as CBOR. The
//! `TableStore` encrypts tables at rest with the node's device encryption key.

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tracing::{debug, warn};
use veilid_core::bytes::Bytes;
use veilid_core::{KeyPair, RecordKey, VeilidAPI};

use crate::error::{MarketError, MarketResult};

/// `TableStore` table holding bid secrets across restarts.
pub const BID_TABLE_NAME: &str = "market_bids";
const BID_TABLE_COLUMNS: u32 = 1;
/// Column of [`BID_TABLE_NAME`]: listing key (string form) -> CBOR `BidEntry`.
const BID_COLUMN: u32 = 0;

/// Per-listing bid data: optional (value, nonce), optional DHT record key,
/// and optional owner keypair for writing to the bid DHT record later.
/// The value/nonce are `None` until the actual bid is placed via `store_bid()`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct BidEntry {
    value: Option<(u64, [u8; 32])>,
    bid_key: Option<RecordKey>,
    /// Owner keypair for the bid DHT record, retained so we can write
    /// MPC route blobs to subkey 1 during MPC route exchange.
    owner_keypair: Option<KeyPair>,
}

impl BidEntry {
    fn to_cbor(&self) -> MarketResult<Bytes> {
        let mut buf = Vec::new();
        ciborium::into_writer(self, &mut buf)
            .map_err(|e| MarketError::Serialization(format!("encode bid entry: {e}")))?;
        Ok(Bytes::from(buf))
    }

    fn from_cbor(bytes: &[u8]) -> MarketResult<Self> {
        ciborium::from_reader(bytes)
            .map_err(|e| MarketError::Serialization(format!("decode bid entry: {e}")))
    }
}

fn table_key(listing_key: &RecordKey) -> Bytes {
    Bytes::from(listing_key.to_string().into_bytes())
}

#[derive(Default)]
struct Inner {
    bids: HashMap<RecordKey, BidEntry>,
    /// Set once persistence is attached. The table is reopened per write
    /// (a cheap lookup of the shared handle) rather than held, so no
    /// `TableDB` handle outlives the node's `TableStore` at shutdown.
    api: Option<VeilidAPI>,
}

impl Inner {
    /// Write one entry through to the `TableStore` (if attached).
    async fn persist(&self, listing_key: &RecordKey, entry: &BidEntry) -> MarketResult<()> {
        let Some(api) = &self.api else {
            return Ok(());
        };
        let db = api.open_table_db(BID_TABLE_NAME, BID_TABLE_COLUMNS).await?;
        db.store(BID_COLUMN, table_key(listing_key), entry.to_cbor()?)
            .await?;
        Ok(())
    }

    /// Apply `f` to the listing's entry, persisting before updating the cache
    /// so the cache never holds a secret that did not reach disk. Runs under
    /// the caller's write lock, so check-and-set in `f` is atomic.
    async fn update(
        &mut self,
        listing_key: &RecordKey,
        f: impl FnOnce(&mut BidEntry) -> MarketResult<()>,
    ) -> MarketResult<()> {
        let mut entry = self.bids.get(listing_key).cloned().unwrap_or_default();
        f(&mut entry)?;
        self.persist(listing_key, &entry).await?;
        self.bids.insert(listing_key.clone(), entry);
        Ok(())
    }
}

/// Stores bid values locally so we can reveal them during MPC.
///
/// Memory-only until [`Self::attach_table_store`] is called; from then on
/// every write goes through to the Veilid `TableStore` first.
#[derive(Clone, Default)]
pub struct BidStorage {
    inner: Arc<RwLock<Inner>>,
}

impl BidStorage {
    /// A memory-only store; call [`Self::attach_table_store`] to persist it.
    pub fn new() -> Self {
        Self::default()
    }

    /// Persist bids in `api`'s `TableStore` and load the ones saved by a
    /// previous run. Returns how many entries were loaded from disk.
    ///
    /// Entries already in memory win over stored ones and are written out
    /// (in one `TableDB` transaction). Undecodable stored entries are skipped
    /// with a warning rather than failing startup. Attaching again is a no-op.
    pub async fn attach_table_store(&self, api: &VeilidAPI) -> MarketResult<usize> {
        let mut inner = self.inner.write().await;
        if inner.api.is_some() {
            debug!("Bid storage already attached to the table store");
            return Ok(0);
        }
        let db = api.open_table_db(BID_TABLE_NAME, BID_TABLE_COLUMNS).await?;

        let mut loaded = 0;
        for key in db.get_keys(BID_COLUMN).await? {
            let listing_key = match std::str::from_utf8(&key)
                .map_err(|e| e.to_string())
                .and_then(|s| RecordKey::try_from(s).map_err(|e| e.to_string()))
            {
                Ok(k) => k,
                Err(e) => {
                    warn!("Skipping stored bid with invalid listing key: {e}");
                    continue;
                }
            };
            let Some(bytes) = db.load(BID_COLUMN, key).await? else {
                continue;
            };
            match BidEntry::from_cbor(&bytes) {
                Ok(entry) => {
                    if let std::collections::hash_map::Entry::Vacant(slot) =
                        inner.bids.entry(listing_key)
                    {
                        slot.insert(entry);
                        loaded += 1;
                    }
                }
                Err(e) => warn!("Skipping stored bid for listing {listing_key}: {e}"),
            }
        }

        // Write out anything recorded before persistence was attached.
        let tx = db.transact();
        for (listing_key, entry) in &inner.bids {
            let staged = match entry.to_cbor() {
                Ok(bytes) => tx.store(BID_COLUMN, table_key(listing_key), bytes).await,
                Err(e) => {
                    tx.rollback();
                    return Err(e);
                }
            };
            if let Err(e) = staged {
                tx.rollback();
                return Err(e.into());
            }
        }
        tx.commit().await?;

        inner.api = Some(api.clone());
        drop(inner);
        debug!("Loaded {loaded} bid(s) from table store '{BID_TABLE_NAME}'");
        Ok(loaded)
    }

    /// Write-through helper for the infallible setters: a persistence
    /// failure keeps the in-memory value (the session can still reveal) and
    /// is logged, since the bid would not survive a restart.
    async fn update_or_warn(&self, listing_key: &RecordKey, f: impl FnOnce(&mut BidEntry)) {
        let mut inner = self.inner.write().await;
        let mut entry = inner.bids.get(listing_key).cloned().unwrap_or_default();
        f(&mut entry);
        if let Err(e) = inner.persist(listing_key, &entry).await {
            warn!("Bid for listing {listing_key} kept in memory only, not persisted: {e}");
        }
        inner.bids.insert(listing_key.clone(), entry);
    }

    /// Store a bid value for later reveal
    pub async fn store_bid(&self, listing_key: &RecordKey, value: u64, nonce: [u8; 32]) {
        self.update_or_warn(listing_key, |e| e.value = Some((value, nonce)))
            .await;
    }

    /// Error returned when a second bid is attempted on the same listing.
    pub fn already_bid_error(listing_key: &RecordKey) -> MarketError {
        MarketError::Validation(format!(
            "A bid has already been placed on listing {listing_key}; re-bidding is not supported"
        ))
    }

    /// Atomically record a placed bid's value/nonce, DHT bid record key and
    /// the bid record's owner keypair in a single persisted write.
    ///
    /// The owner keypair is retained so we can write MPC route blobs to the
    /// bid record's subkey 1 during DHT-backed MPC route exchange; recording
    /// it in the same write means a crash cannot leave a committed bid
    /// without its owner.
    ///
    /// Refuses with a `Validation` error if a bid key is already committed
    /// for this listing: overwriting the local value/nonce would no longer
    /// match the first `BidRecord` commitment that peers and the seller's
    /// registry keep (both dedup by bidder), breaking verification.
    ///
    /// The check, the `TableStore` write and the cache update happen under
    /// one write lock; if the write fails nothing is recorded and the error
    /// is returned.
    pub async fn commit_bid(
        &self,
        listing_key: &RecordKey,
        value: u64,
        nonce: [u8; 32],
        bid_key: &RecordKey,
        owner: KeyPair,
    ) -> MarketResult<()> {
        self.inner
            .write()
            .await
            .update(listing_key, |entry| {
                if entry.bid_key.is_some() {
                    return Err(Self::already_bid_error(listing_key));
                }
                entry.value = Some((value, nonce));
                entry.bid_key = Some(bid_key.clone());
                entry.owner_keypair = Some(owner);
                Ok(())
            })
            .await
    }

    /// Store the bid record key for later coordination
    pub async fn store_bid_key(&self, listing_key: &RecordKey, bid_key: &RecordKey) {
        self.update_or_warn(listing_key, |e| e.bid_key = Some(bid_key.clone()))
            .await;
    }

    /// Retrieve a bid value for MPC execution.
    /// Returns `None` if only the bid key has been stored (no actual value yet).
    pub async fn get_bid(&self, listing_key: &RecordKey) -> Option<(u64, [u8; 32])> {
        let inner = self.inner.read().await;
        inner.bids.get(listing_key).and_then(|e| e.value)
    }

    /// Retrieve the bid record key
    pub async fn get_bid_key(&self, listing_key: &RecordKey) -> Option<RecordKey> {
        let inner = self.inner.read().await;
        inner.bids.get(listing_key).and_then(|e| e.bid_key.clone())
    }

    /// Retrieve the stored owner keypair for a bid DHT record.
    pub async fn get_bid_owner(&self, listing_key: &RecordKey) -> Option<KeyPair> {
        let inner = self.inner.read().await;
        inner
            .bids
            .get(listing_key)
            .and_then(|e| e.owner_keypair.clone())
    }

    /// Check if we have a bid value for this listing.
    /// Returns `false` if only the bid key has been stored.
    pub async fn has_bid(&self, listing_key: &RecordKey) -> bool {
        let inner = self.inner.read().await;
        inner
            .bids
            .get(listing_key)
            .is_some_and(|e| e.value.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::mocks::{make_test_record_key, OfflineVeilid};
    use veilid_core::{BareKeyPair, BarePublicKey, BareSecretKey, CRYPTO_KIND_VLD0};

    fn make_test_keypair(id: u8) -> KeyPair {
        KeyPair::new(
            CRYPTO_KIND_VLD0,
            BareKeyPair::new(
                BarePublicKey::new(&[id; 32]),
                BareSecretKey::new(&[id.wrapping_add(1); 32]),
            ),
        )
    }

    /// A fresh store attached to `api`, as after a node restart.
    async fn reopened(api: &VeilidAPI) -> (BidStorage, usize) {
        let storage = BidStorage::new();
        let loaded = storage.attach_table_store(api).await.unwrap();
        (storage, loaded)
    }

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
        let first_owner = make_test_keypair(1);
        storage
            .commit_bid(
                &listing_key,
                100,
                [1u8; 32],
                &first_key,
                first_owner.clone(),
            )
            .await
            .unwrap();

        let second = storage
            .commit_bid(
                &listing_key,
                200,
                [2u8; 32],
                &make_test_record_key(12),
                make_test_keypair(2),
            )
            .await;
        assert!(matches!(second, Err(MarketError::Validation(_))));

        // First bid's value, nonce, key and owner are preserved.
        assert_eq!(storage.get_bid(&listing_key).await, Some((100, [1u8; 32])));
        assert_eq!(storage.get_bid_key(&listing_key).await, Some(first_key));
        assert_eq!(storage.get_bid_owner(&listing_key).await, Some(first_owner));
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
                    make_test_keypair(1),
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

    #[test]
    fn test_bid_entry_cbor_round_trip() {
        let entry = BidEntry {
            value: Some((42, [7u8; 32])),
            bid_key: Some(make_test_record_key(1)),
            owner_keypair: Some(make_test_keypair(3)),
        };
        let bytes = entry.to_cbor().unwrap();
        assert_eq!(BidEntry::from_cbor(&bytes).unwrap(), entry);
        assert!(BidEntry::from_cbor(b"not cbor").is_err());
    }

    #[tokio::test]
    async fn test_persisted_bid_survives_restart() {
        let veilid = OfflineVeilid::start().await;
        let listing_key = make_test_record_key(30);
        let bid_key = make_test_record_key(31);
        let owner = make_test_keypair(9);

        let (storage, loaded) = reopened(&veilid.api).await;
        assert_eq!(loaded, 0);
        storage
            .commit_bid(&listing_key, 750, [5u8; 32], &bid_key, owner.clone())
            .await
            .unwrap();
        drop(storage);

        let (restored, loaded) = reopened(&veilid.api).await;
        assert_eq!(loaded, 1);
        assert_eq!(restored.get_bid(&listing_key).await, Some((750, [5u8; 32])));
        assert_eq!(restored.get_bid_key(&listing_key).await, Some(bid_key));
        assert_eq!(restored.get_bid_owner(&listing_key).await, Some(owner));
        assert!(restored.has_bid(&listing_key).await);

        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn test_commit_bid_refusal_survives_restart() {
        let veilid = OfflineVeilid::start().await;
        let listing_key = make_test_record_key(40);
        let first_key = make_test_record_key(41);
        let first_owner = make_test_keypair(4);

        let (storage, _) = reopened(&veilid.api).await;
        storage
            .commit_bid(
                &listing_key,
                100,
                [1u8; 32],
                &first_key,
                first_owner.clone(),
            )
            .await
            .unwrap();
        drop(storage);

        let (restored, _) = reopened(&veilid.api).await;
        let second = restored
            .commit_bid(
                &listing_key,
                200,
                [2u8; 32],
                &make_test_record_key(42),
                make_test_keypair(5),
            )
            .await;
        assert!(matches!(second, Err(MarketError::Validation(_))));
        drop(restored);

        // The refused bid was not written to disk either.
        let (again, _) = reopened(&veilid.api).await;
        assert_eq!(again.get_bid(&listing_key).await, Some((100, [1u8; 32])));
        assert_eq!(again.get_bid_key(&listing_key).await, Some(first_key));
        assert_eq!(again.get_bid_owner(&listing_key).await, Some(first_owner));

        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn test_concurrent_commit_bid_persists_exactly_one() {
        let veilid = OfflineVeilid::start().await;
        let listing_key = make_test_record_key(50);
        let (storage, _) = reopened(&veilid.api).await;

        let attempts = (0u8..8).map(|i| {
            let storage = storage.clone();
            let listing_key = listing_key.clone();
            tokio::spawn(async move {
                storage
                    .commit_bid(
                        &listing_key,
                        u64::from(i),
                        [i; 32],
                        &make_test_record_key(60 + u64::from(i)),
                        make_test_keypair(i),
                    )
                    .await
                    .map(|()| i)
            })
        });
        let mut winners = Vec::new();
        for attempt in attempts.collect::<Vec<_>>() {
            if let Ok(i) = attempt.await.unwrap() {
                winners.push(i);
            }
        }
        assert_eq!(winners.len(), 1);
        let winner = winners[0];
        drop(storage);

        let (restored, _) = reopened(&veilid.api).await;
        assert_eq!(
            restored.get_bid(&listing_key).await,
            Some((u64::from(winner), [winner; 32]))
        );

        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn test_attach_writes_out_memory_entries() {
        let veilid = OfflineVeilid::start().await;
        let listing_key = make_test_record_key(70);

        let storage = BidStorage::new();
        storage.store_bid(&listing_key, 321, [3u8; 32]).await;
        assert_eq!(storage.attach_table_store(&veilid.api).await.unwrap(), 0);
        // Attaching again is a no-op.
        assert_eq!(storage.attach_table_store(&veilid.api).await.unwrap(), 0);
        drop(storage);

        let (restored, loaded) = reopened(&veilid.api).await;
        assert_eq!(loaded, 1);
        assert_eq!(restored.get_bid(&listing_key).await, Some((321, [3u8; 32])));

        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn test_attach_skips_corrupt_entries() {
        let veilid = OfflineVeilid::start().await;
        let good_key = make_test_record_key(80);
        {
            let db = veilid
                .api
                .open_table_db(BID_TABLE_NAME, BID_TABLE_COLUMNS)
                .await
                .unwrap();
            db.store(BID_COLUMN, Bytes::from_static(b"not-a-key"), Bytes::new())
                .await
                .unwrap();
            db.store(
                BID_COLUMN,
                table_key(&make_test_record_key(81)),
                Bytes::from_static(b"\xff garbage"),
            )
            .await
            .unwrap();
            let good = BidEntry {
                value: Some((9, [9u8; 32])),
                ..BidEntry::default()
            };
            db.store(BID_COLUMN, table_key(&good_key), good.to_cbor().unwrap())
                .await
                .unwrap();
        }

        let (storage, loaded) = reopened(&veilid.api).await;
        assert_eq!(loaded, 1);
        assert_eq!(storage.get_bid(&good_key).await, Some((9, [9u8; 32])));

        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn test_memory_only_store_survives_detached_api() {
        // After the node's API shuts down, writes fail to persist but the
        // in-memory value is kept for the current session.
        let veilid = OfflineVeilid::start().await;
        let listing_key = make_test_record_key(90);
        let (storage, _) = reopened(&veilid.api).await;
        veilid.shutdown().await;

        storage.store_bid(&listing_key, 11, [1u8; 32]).await;
        assert_eq!(storage.get_bid(&listing_key).await, Some((11, [1u8; 32])));
        let commit = storage
            .commit_bid(
                &make_test_record_key(91),
                1,
                [0u8; 32],
                &listing_key,
                make_test_keypair(1),
            )
            .await;
        assert!(commit.is_err());
        assert_eq!(storage.get_bid_key(&make_test_record_key(91)).await, None);
    }
}
