//! Mock DHT store for testing.

use crate::error::{MarketError, MarketResult};
use crate::traits::DhtStore;
use crate::veilid::dht::{DhtWatch, ValueChange, WatchHub};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;
use veilid_core::{PublicKey, RecordKey, ValueSubkeyRangeSet};

#[derive(Debug, Clone)]
pub struct MockOwnedRecord {
    pub key: RecordKey,
}

impl MockOwnedRecord {
    fn new(id: u64) -> Self {
        // Create a deterministic RecordKey from the id
        Self {
            key: make_test_record_key(id),
        }
    }
}

/// Create a test record key for mock purposes.
/// Uses the VLD0 crypto kind with deterministic bytes.
pub fn make_test_record_key(id: u64) -> RecordKey {
    // Create a key string in the format expected by veilid
    // VLD0:base64url_encoded_32_bytes
    let mut key_bytes = [0u8; 32];
    key_bytes[..8].copy_from_slice(&id.to_le_bytes());
    // Fill rest with a pattern
    for (j, byte) in key_bytes[8..32].iter_mut().enumerate() {
        *byte = ((id >> ((j % 8) * 8)) & 0xFF) as u8;
    }

    let encoded = data_encoding::BASE64URL_NOPAD.encode(&key_bytes);
    let key_str = format!("VLD0:{encoded}");
    #[allow(clippy::expect_used)]
    RecordKey::try_from(key_str.as_str()).expect("Should create valid RecordKey")
}

/// Create a test public key for mock purposes.
pub fn make_test_public_key(id: u8) -> veilid_core::PublicKey {
    let mut key_bytes = [id; 32];
    // Make it slightly different to avoid collisions
    key_bytes[0] = id;
    key_bytes[1] = id.wrapping_add(1);

    let encoded = data_encoding::BASE64URL_NOPAD.encode(&key_bytes);
    let key_str = format!("VLD0:{encoded}");
    #[allow(clippy::expect_used)]
    veilid_core::PublicKey::try_from(key_str.as_str()).expect("Should create valid PublicKey")
}

/// Storage for a single DHT record with multiple subkeys.
#[derive(Debug, Clone, Default)]
struct RecordStorage {
    subkeys: HashMap<u32, Vec<u8>>,
}

/// Types of failures that can be simulated.
#[derive(Debug, Clone)]
pub enum MockDhtFailure {
    /// Fail all operations.
    All,
    /// Fail only read operations.
    Reads,
    /// Fail only write operations.
    Writes,
}

#[derive(Debug)]
struct MockDhtInner {
    /// Storage for all records: Map<record_key_string, RecordStorage>
    storage: RwLock<HashMap<String, RecordStorage>>,
    /// Counter for generating unique record IDs.
    next_id: AtomicU64,
    /// Track which node created each record (for ownership simulation).
    record_owners: RwLock<HashMap<String, PublicKey>>,
    /// Whether to simulate failures.
    fail_mode: RwLock<Option<MockDhtFailure>>,
    /// Each node's watch subscriptions (a Veilid node has its own update stream).
    watch_hubs: parking_lot::Mutex<HashMap<PublicKey, WatchHub>>,
}

impl MockDhtInner {
    fn new() -> Self {
        Self {
            storage: RwLock::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            record_owners: RwLock::new(HashMap::new()),
            fail_mode: RwLock::new(None),
            watch_hubs: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    fn watch_hub(&self, node: &PublicKey) -> WatchHub {
        self.watch_hubs
            .lock()
            .entry(node.clone())
            .or_default()
            .clone()
    }

    /// Report a write to every other node watching the subkey, as the
    /// record's storage nodes would. The writer hears nothing back.
    fn notify_watchers(&self, writer: &PublicKey, key: &RecordKey, subkey: u32, value: &[u8]) {
        let hubs: Vec<WatchHub> = self
            .watch_hubs
            .lock()
            .iter()
            .filter(|(node, _)| *node != writer)
            .map(|(_, hub)| hub.clone())
            .collect();
        for hub in hubs {
            hub.publish(ValueChange {
                key: key.clone(),
                subkeys: ValueSubkeyRangeSet::single(subkey),
                value: Some(value.to_vec()),
            });
        }
    }
}

/// Mock DHT store for testing.
///
/// Simulates a DHT network where all parties sharing the same underlying
/// `SharedDhtHandle` see the same state. Each `MockDht` carries a `node_id`
/// representing the party using this view.
///
/// For single-party unit tests, use `MockDht::new()` (defaults to party 0).
/// For multi-party integration tests, use `SharedDhtHandle` to create views.
#[derive(Debug, Clone)]
pub struct MockDht {
    inner: Arc<MockDhtInner>,
    node_id: PublicKey,
}

/// Backward-compatibility alias.
pub type SharedMockDht = MockDht;

/// Handle to shared DHT storage for creating party views.
#[derive(Debug, Clone)]
pub struct SharedDhtHandle {
    inner: Arc<MockDhtInner>,
}

impl SharedDhtHandle {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(MockDhtInner::new()),
        }
    }

    /// Create a view of the shared DHT for a specific party.
    pub fn create_party_view(&self, node_id: PublicKey) -> MockDht {
        MockDht {
            inner: self.inner.clone(),
            node_id,
        }
    }
}

impl Default for SharedDhtHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl MockDht {
    /// Create a new single-party mock DHT (uses `make_test_public_key(0)`).
    ///
    /// For multi-party tests, use `SharedDhtHandle` instead.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(MockDhtInner::new()),
            node_id: make_test_public_key(0),
        }
    }

    pub fn node_id(&self) -> PublicKey {
        self.node_id.clone()
    }

    pub async fn set_fail_mode(&self, mode: Option<MockDhtFailure>) {
        *self.inner.fail_mode.write().await = mode;
    }

    async fn should_fail(&self, is_write: bool) -> bool {
        let mode = self.inner.fail_mode.read().await;
        match &*mode {
            None => false,
            Some(MockDhtFailure::All) => true,
            Some(MockDhtFailure::Reads) => !is_write,
            Some(MockDhtFailure::Writes) => is_write,
        }
    }

    pub async fn has_record(&self, key: &RecordKey) -> bool {
        let storage = self.inner.storage.read().await;
        storage.contains_key(&key.to_string())
    }

    pub async fn record_count(&self) -> usize {
        self.inner.storage.read().await.len()
    }

    /// Simulate this node's Veilid watch on `key` dying (expiry, storage node
    /// churn). Subscribers get what `DHTOperations::handle_value_change`
    /// sends once it has re-armed the watch: a re-read request (`value: None`)
    /// for every watched subkey, since changes in between went unreported.
    pub fn expire_watch(&self, key: &RecordKey) -> usize {
        self.inner.watch_hub(&self.node_id).publish_refetch(key)
    }
}

impl Default for MockDht {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl DhtStore for MockDht {
    type OwnedRecord = MockOwnedRecord;

    async fn create_record(&self) -> MarketResult<Self::OwnedRecord> {
        if self.should_fail(true).await {
            return Err(MarketError::Dht("MockDht: simulated create failure".into()));
        }

        let id = self.inner.next_id.fetch_add(1, Ordering::SeqCst);
        let record = MockOwnedRecord::new(id);

        self.inner
            .storage
            .write()
            .await
            .insert(record.key.to_string(), RecordStorage::default());

        // Track ownership
        self.inner
            .record_owners
            .write()
            .await
            .insert(record.key.to_string(), self.node_id.clone());

        Ok(record)
    }

    fn record_key(record: &Self::OwnedRecord) -> RecordKey {
        record.key.clone()
    }

    async fn get_value(&self, key: &RecordKey) -> MarketResult<Option<Vec<u8>>> {
        self.get_subkey(key, 0).await
    }

    async fn set_value(&self, record: &Self::OwnedRecord, value: Vec<u8>) -> MarketResult<()> {
        self.set_subkey(record, 0, value).await
    }

    async fn get_subkey(&self, key: &RecordKey, subkey: u32) -> MarketResult<Option<Vec<u8>>> {
        if self.should_fail(false).await {
            return Err(MarketError::Dht("MockDht: simulated read failure".into()));
        }

        let key_str = key.to_string();
        let storage = self.inner.storage.read().await;
        Ok(storage
            .get(&key_str)
            .and_then(|r| r.subkeys.get(&subkey).cloned()))
    }

    async fn set_subkey(
        &self,
        record: &Self::OwnedRecord,
        subkey: u32,
        value: Vec<u8>,
    ) -> MarketResult<()> {
        if self.should_fail(true).await {
            return Err(MarketError::Dht("MockDht: simulated write failure".into()));
        }

        let key_str = record.key.to_string();

        // Verify ownership: only the creator can write to a record
        {
            let owners = self.inner.record_owners.read().await;
            if let Some(owner) = owners.get(&key_str) {
                if owner != &self.node_id {
                    return Err(MarketError::Dht(format!(
                        "MockDht: node {} does not own record {} (owned by {})",
                        self.node_id, key_str, owner
                    )));
                }
            }
        }

        // Validate bounds before acquiring write lock
        if subkey >= u32::from(crate::config::DHT_SUBKEY_COUNT) {
            return Err(MarketError::Dht(format!(
                "MockDht: subkey {} exceeds max {} for record {}",
                subkey,
                crate::config::DHT_SUBKEY_COUNT - 1,
                key_str
            )));
        }
        if value.len() > crate::traits::dht::MAX_DHT_VALUE_SIZE {
            return Err(MarketError::Dht(format!(
                "MockDht: value size {} exceeds max {} bytes",
                value.len(),
                crate::traits::dht::MAX_DHT_VALUE_SIZE
            )));
        }

        // Reject writes to nonexistent records
        let mut storage = self.inner.storage.write().await;
        let record_storage = storage
            .get_mut(&key_str)
            .ok_or_else(|| MarketError::Dht(format!("MockDht: record {key_str} does not exist")))?;
        record_storage.subkeys.insert(subkey, value.clone());
        drop(storage);

        self.inner
            .notify_watchers(&self.node_id, &record.key, subkey, &value);
        Ok(())
    }

    async fn delete_record(&self, key: &RecordKey) -> MarketResult<()> {
        if self.should_fail(true).await {
            return Err(MarketError::Dht("MockDht: simulated delete failure".into()));
        }

        let key_str = key.to_string();
        self.inner.storage.write().await.remove(&key_str);
        self.inner.record_owners.write().await.remove(&key_str);
        Ok(())
    }

    async fn watch_subkeys(
        &self,
        key: &RecordKey,
        subkeys: ValueSubkeyRangeSet,
    ) -> MarketResult<DhtWatch> {
        if self.should_fail(false).await {
            return Err(MarketError::Dht("MockDht: simulated watch failure".into()));
        }
        // Veilid can only watch a record it can open.
        if !self.has_record(key).await {
            return Err(MarketError::Dht(format!(
                "MockDht: record {key} does not exist"
            )));
        }
        Ok(self
            .inner
            .watch_hub(&self.node_id)
            .subscribe(key, subkeys, None, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn two_nodes() -> (MockDht, MockDht, MockOwnedRecord) {
        let shared = SharedDhtHandle::new();
        let writer = shared.create_party_view(make_test_public_key(1));
        let reader = shared.create_party_view(make_test_public_key(2));
        let record = writer.create_record().await.unwrap();
        (writer, reader, record)
    }

    #[tokio::test]
    async fn watchers_hear_other_nodes_writes_not_their_own() {
        let (writer, reader, record) = two_nodes().await;
        let mut theirs = reader
            .watch_subkeys(&record.key, ValueSubkeyRangeSet::single(1))
            .await
            .unwrap();
        let mut mine = writer
            .watch_subkeys(&record.key, ValueSubkeyRangeSet::full())
            .await
            .unwrap();

        writer
            .set_subkey(&record, 0, b"unwatched".to_vec())
            .await
            .unwrap();
        writer
            .set_subkey(&record, 1, b"bid".to_vec())
            .await
            .unwrap();

        let change = theirs.try_recv().unwrap();
        assert_eq!(change.key, record.key);
        assert_eq!(change.value_for(1), Some(&b"bid"[..]));
        assert!(theirs.try_recv().is_none(), "subkey 0 is not watched");
        assert!(mine.try_recv().is_none(), "own writes are not echoed");
    }

    #[tokio::test]
    async fn watching_requires_an_existing_record() {
        let dht = MockDht::new();
        let missing = make_test_record_key(999);
        assert!(dht
            .watch_subkeys(&missing, ValueSubkeyRangeSet::full())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn expired_watch_asks_for_a_reread() {
        let (_writer, reader, record) = two_nodes().await;
        let mut watch = reader
            .watch_subkeys(&record.key, ValueSubkeyRangeSet::single_range(0, 1))
            .await
            .unwrap();
        assert_eq!(reader.expire_watch(&record.key), 1);
        let change = watch.try_recv().unwrap();
        assert!(change.value.is_none());
        assert_eq!(change.subkeys, ValueSubkeyRangeSet::single_range(0, 1));
    }
}
