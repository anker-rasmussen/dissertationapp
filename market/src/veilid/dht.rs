//! DHT access for one Veilid node: records ([`RecordPool`]), reads and
//! writes ([`DHTOperations`]) and change notifications ([`WatchHub`]).

pub mod record_pool;
pub mod watch;

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use tracing::{debug, info, warn};
use veilid_core::{
    DHTSchema, KeyPair, RecordKey, ValueSubkeyRangeSet, VeilidAPI, VeilidAPIError,
    VeilidValueChange,
};

pub use record_pool::{read_only_open_options, RecordHandle, RecordPool};
pub use watch::{DhtWatch, IdleHook, ValueChange, WatchHub};

use crate::config::DHT_SUBKEY_COUNT;
use crate::error::{MarketError, MarketResult};
use crate::traits::dht::MAX_DHT_VALUE_SIZE;
use crate::traits::DhtStore;

/// Bound on waiting for offline subkey writes to reach the network after a set.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(10);

/// DHT state shared by every [`DHTOperations`] of one node.
struct NodeDht {
    pool: RecordPool,
    watches: WatchHub,
    /// Serializes installing, widening, re-arming and cancelling Veilid watches.
    watch_control: tokio::sync::Mutex<()>,
}

impl NodeDht {
    fn new(api: VeilidAPI) -> Self {
        Self {
            pool: RecordPool::new(api),
            watches: WatchHub::new(),
            watch_control: tokio::sync::Mutex::new(()),
        }
    }

    /// Cancel the Veilid watch on `key` unless it was re-subscribed meanwhile.
    async fn cancel_watch_if_idle(&self, key: RecordKey) {
        let _control = self.watch_control.lock().await;
        if self.watches.watched_subkeys(&key).is_some() || !self.pool.is_open(&key) {
            // Re-subscribed, or closing the record has cancelled it already.
            return;
        }
        let cancelled = match self.pool.api().routing_context() {
            Ok(rc) => rc.cancel_dht_watch(key.clone(), None).await,
            Err(e) => Err(e),
        };
        if let Err(e) = cancelled {
            debug!(key = %key, "cancel_dht_watch failed: {e}");
        }
    }

    /// Re-install the Veilid watch on `key` after it died, then ask
    /// subscribers to re-read (changes in between were not reported).
    async fn rewatch(&self, key: RecordKey) {
        let _control = self.watch_control.lock().await;
        let Some(subkeys) = self.watches.watched_subkeys(&key) else {
            return;
        };
        let rewatched = match self.pool.api().routing_context() {
            Ok(rc) => {
                rc.watch_dht_values(key.clone(), Some(subkeys), None, None)
                    .await
            }
            Err(e) => Err(e),
        };
        match rewatched {
            Ok(true) => debug!(key = %key, "Re-armed DHT watch"),
            Ok(false) => warn!(key = %key, "DHT watch could not be re-armed"),
            Err(e) => warn!(key = %key, "Re-arming DHT watch failed: {e}"),
        }
        self.watches.publish_refetch(&key);
    }
}

/// Node-scoped DHT state, keyed by [`node_scope`].
///
/// `VeilidNode::dht_operations` builds a fresh [`DHTOperations`] per call, but
/// open records and watches belong to the node: every instance on one node must
/// share one pool and one hub, or one instance's close would end another's
/// open record (Veilid's open/close are not reference counted).
static NODES: LazyLock<Mutex<HashMap<String, Arc<NodeDht>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Identifies a running node within this process: two live nodes cannot share
/// a table store.
fn node_scope(api: &VeilidAPI) -> String {
    api.config().map_or_else(
        |_| String::new(),
        |config| {
            format!(
                "{}\n{}\n{}",
                config.program_name, config.namespace, config.table_store.directory
            )
        },
    )
}

fn node_dht(api: &VeilidAPI) -> Arc<NodeDht> {
    let scope = node_scope(api);
    let mut nodes = NODES.lock();
    // A node that shut down took its open records with it.
    nodes.retain(|_, node| !node.pool.api().is_shutdown());
    Arc::clone(
        nodes
            .entry(scope)
            .or_insert_with(|| Arc::new(NodeDht::new(api.clone()))),
    )
}

fn dht_error(context: &'static str) -> impl FnOnce(VeilidAPIError) -> MarketError {
    move |e| MarketError::Dht(format!("{context}: {e}"))
}

fn check_value_size(len: usize) -> MarketResult<()> {
    if len > MAX_DHT_VALUE_SIZE {
        return Err(MarketError::Dht(format!(
            "DHT value size {len} exceeds maximum {MAX_DHT_VALUE_SIZE} bytes"
        )));
    }
    Ok(())
}

/// Interval between reads while waiting for a record to become visible.
const VISIBILITY_RETRY_INTERVAL: Duration = Duration::from_millis(500);

/// Run `fetch` until it yields a value or `timeout` elapses.
///
/// A record another node created moments ago may not be readable here yet:
/// the open's network inspect answers `KeyNotFound`, or the subkey has no
/// value. Both mean "not yet", so errors and `None` alike are retried; on
/// timeout the last error is returned (`NotFound` naming `what` for `None`).
pub async fn fetch_when_visible<T, F, Fut>(
    what: &str,
    timeout: Duration,
    mut fetch: F,
) -> MarketResult<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = MarketResult<Option<T>>>,
{
    let start = tokio::time::Instant::now();
    loop {
        let err = match fetch().await {
            Ok(Some(value)) => return Ok(value),
            Ok(None) => MarketError::NotFound(format!("{what} has no value yet")),
            Err(e) => e,
        };
        if start.elapsed() >= timeout {
            return Err(err);
        }
        debug!("{what} not readable yet, retrying: {err}");
        tokio::time::sleep(VISIBILITY_RETRY_INTERVAL).await;
    }
}

/// DHT operations wrapper for Veilid.
///
/// Always uses Veilid's default safe routing, in both devnet and production.
/// Instances are cheap and every instance on one node shares its open records
/// and watches.
#[derive(Clone)]
pub struct DHTOperations {
    api: VeilidAPI,
    node: Arc<NodeDht>,
    flush_timeout: Duration,
}

/// A DHT record with its owner keypair for write access
#[derive(Clone)]
pub struct OwnedDHTRecord {
    pub key: RecordKey,
    pub owner: KeyPair,
}

impl DHTOperations {
    pub fn new(api: VeilidAPI) -> Self {
        let node = node_dht(&api);
        Self {
            api,
            node,
            flush_timeout: FLUSH_TIMEOUT,
        }
    }

    /// Bound the post-write wait for offline writes to reach the network
    /// (default 10 s).
    #[must_use]
    pub const fn with_flush_timeout(mut self, timeout: Duration) -> Self {
        self.flush_timeout = timeout;
        self
    }

    /// Get a routing context using Veilid's default safe routing.
    pub fn routing_context(&self) -> MarketResult<veilid_core::RoutingContext> {
        self.api
            .routing_context()
            .map_err(dht_error("Failed to get routing context"))
    }

    pub const fn api(&self) -> &VeilidAPI {
        &self.api
    }

    /// The node's pool of open records.
    pub fn records(&self) -> &RecordPool {
        &self.node.pool
    }

    /// Wait until the node is attached with PublicInternet ready (Veilid's
    /// default attachment condition), at most `timeout`.
    pub async fn wait_until_online(&self, timeout: Duration) -> MarketResult<()> {
        self.api
            .wait_for_attachment_condition(None, Some(timeout))
            .await
            .map(|_| ())
            .map_err(|e| match e {
                VeilidAPIError::Timeout => {
                    MarketError::Timeout(format!("Network not ready after {timeout:?}"))
                }
                e => MarketError::Network(format!("Waiting for attachment failed: {e}")),
            })
    }

    /// Close every record this node holds open. Call once at shutdown, before
    /// `VeilidAPI::shutdown` (which would otherwise close them unflushed).
    pub async fn close_all(&self) -> usize {
        self.node.pool.close_all().await
    }

    /// Create a new DHT record with the default crypto system (VLD0)
    /// Returns the OwnedDHTRecord that includes the owner keypair for write access
    #[tracing::instrument(skip_all)]
    pub async fn create_dht_record(&self) -> MarketResult<OwnedDHTRecord> {
        // - Subkey 0: Primary data (e.g., listing)
        // - Subkey 1: Bid announcement registry (G-Set CRDT)
        let schema =
            DHTSchema::dflt(DHT_SUBKEY_COUNT).map_err(dht_error("Failed to create DHT schema"))?;
        let handle = self
            .node
            .pool
            .create(schema, None)
            .await
            .map_err(dht_error("Failed to create DHT record"))?;
        let key = handle.key().clone();
        let owner = handle.writer().cloned();
        handle.release().await;
        let owner = owner.ok_or_else(|| {
            MarketError::Dht("Record was created but owner keypair is missing".into())
        })?;

        info!(key = %key, "Created DHT record");
        Ok(OwnedDHTRecord { key, owner })
    }

    /// Set a value at a specific subkey (requires write access)
    pub async fn set_value_at_subkey(
        &self,
        record: &OwnedDHTRecord,
        subkey: u32,
        value: Vec<u8>,
    ) -> MarketResult<()> {
        check_value_size(value.len())?;
        let bytes = value.len();
        let handle = self
            .node
            .pool
            .open_write(&record.key, record.owner.clone())
            .await
            .map_err(dht_error("Failed to open DHT record for writing"))?;

        let written = {
            let _writes = handle.lock_writes().await;
            handle.set(subkey, value).await.map_err(|e| {
                MarketError::Dht(format!("Failed to set DHT value at subkey {subkey}: {e}"))
            })
        };
        if written.is_ok() {
            flush_after_write(&handle, subkey, self.flush_timeout).await;
        }
        handle.release().await;
        written?;

        info!(key = %record.key, bytes, subkey, "Set DHT value");
        Ok(())
    }

    /// Atomic read-modify-write on one subkey of our own record.
    ///
    /// Reads the local copy (no network refresh: we are the only writer, so
    /// it is authoritative), applies `transform`, and writes the result back,
    /// holding the record's write lock so concurrent cycles cannot interleave.
    #[tracing::instrument(skip_all, fields(key = %record.key, subkey))]
    pub async fn read_modify_write_subkey(
        &self,
        record: &OwnedDHTRecord,
        subkey: u32,
        transform: impl FnOnce(Option<Vec<u8>>) -> MarketResult<Vec<u8>>,
    ) -> MarketResult<()> {
        let handle = self
            .node
            .pool
            .open_write(&record.key, record.owner.clone())
            .await
            .map_err(dht_error("Failed to open DHT record for read-modify-write"))?;

        let written = async {
            let _writes = handle.lock_writes().await;
            let current = handle.get(subkey, false).await.map_err(|e| {
                MarketError::Dht(format!("Failed to read subkey {subkey} during RMW: {e}"))
            })?;
            let new_value = transform(current.map(|d| d.data().to_vec()))?;
            check_value_size(new_value.len())?;
            handle.set(subkey, new_value).await.map_err(|e| {
                MarketError::Dht(format!("Failed to write subkey {subkey} during RMW: {e}"))
            })?;
            Ok(())
        }
        .await;
        if written.is_ok() {
            flush_after_write(&handle, subkey, self.flush_timeout).await;
        }
        handle.release().await;
        written
    }

    /// Get a value from a specific subkey
    /// Returns None if the value hasn't been set yet
    /// When force_refresh is true, fetches the latest value from the network
    pub async fn get_value_at_subkey(
        &self,
        key: &RecordKey,
        subkey: u32,
        force_refresh: bool,
    ) -> MarketResult<Option<Vec<u8>>> {
        let handle = self
            .node
            .pool
            .open_read(key)
            .await
            .map_err(dht_error("Failed to open DHT record for reading"))?;
        let read = handle.get(subkey, force_refresh).await;
        handle.release().await;

        let value = read
            .map_err(|e| {
                MarketError::Dht(format!("Failed to get DHT value from subkey {subkey}: {e}"))
            })?
            .map(|data| data.data().to_vec());
        if let Some(data) = &value {
            debug!(key = %key, subkey, bytes = data.len(), "Retrieved DHT value");
        } else {
            debug!(key = %key, subkey, "No DHT value");
        }
        Ok(value)
    }

    /// Delete a DHT record from the local store.
    pub async fn delete_dht_record(&self, key: &RecordKey) -> MarketResult<()> {
        self.node
            .pool
            .delete(key)
            .await
            .map_err(dht_error("Failed to delete DHT record"))?;
        debug!(key = %key, "Deleted DHT record");
        Ok(())
    }

    /// Subscribe to changes other nodes make to `subkeys` of `key`.
    ///
    /// Installs (or widens) the node's single Veilid watch on the record and
    /// keeps the record open while any subscription lives; the watch is
    /// cancelled when the last subscription is dropped. Notifications arrive
    /// only once the update dispatcher forwards them to
    /// [`Self::handle_value_change`].
    pub async fn watch_dht_values(
        &self,
        key: &RecordKey,
        subkeys: ValueSubkeyRangeSet,
    ) -> MarketResult<DhtWatch> {
        let _control = self.node.watch_control.lock().await;
        let record = self
            .node
            .pool
            .open_read(key)
            .await
            .map_err(dht_error("Failed to open DHT record to watch"))?;
        let current = self.node.watches.watched_subkeys(key);
        let wanted = current
            .as_ref()
            .map_or_else(|| subkeys.clone(), |current| current.union(&subkeys));
        if current.as_ref() != Some(&wanted) {
            // One watch per record: this replaces any narrower one in place.
            let active = record
                .watch(wanted)
                .await
                .map_err(dht_error("Failed to watch DHT record"))?;
            if !active {
                warn!(key = %key, "DHT watch not active after watch_dht_values");
            }
        }
        Ok(self.node.watches.subscribe(
            key,
            subkeys,
            Some(self.idle_hook(key)),
            Some(Box::new(record)),
        ))
    }

    fn idle_hook(&self, key: &RecordKey) -> IdleHook {
        let node: Weak<NodeDht> = Arc::downgrade(&self.node);
        let key = key.clone();
        Box::new(move || {
            let (Some(node), Ok(runtime)) = (node.upgrade(), tokio::runtime::Handle::try_current())
            else {
                return;
            };
            runtime.spawn(async move { node.cancel_watch_if_idle(key).await });
        })
    }

    /// Route a `VeilidUpdate::ValueChange` to this node's watch subscribers.
    ///
    /// The update dispatcher calls this; the hook is one arm in
    /// `AuctionCoordinator::dispatch_veilid_update`:
    ///
    /// ```ignore
    /// veilid_core::VeilidUpdate::ValueChange(change) => self.dht.handle_value_change(&change),
    /// ```
    ///
    /// A change with `count == 0` or no subkeys means Veilid's watch died
    /// (expired, or the watching node went away): it is re-armed and the
    /// subscribers are told to re-read. Must run inside a Tokio runtime.
    pub fn handle_value_change(&self, change: &VeilidValueChange) {
        let watches = &self.node.watches;
        if !change.subkeys.is_empty() {
            let delivered = watches.publish(ValueChange {
                key: change.key.clone(),
                subkeys: change.subkeys.clone(),
                value: change.value.as_ref().map(|v| v.data().to_vec()),
            });
            debug!(key = %change.key, subkeys = %change.subkeys, delivered, "DHT value change");
        }
        let died = change.count == 0 || change.subkeys.is_empty();
        if died && watches.watched_subkeys(&change.key).is_some() {
            let node = Arc::clone(&self.node);
            let key = change.key.clone();
            tokio::spawn(async move { node.rewatch(key).await });
        }
    }
}

/// Wait for the write to reach the network before returning.
///
/// Peers fetch records as soon as we announce their keys, but set_dht_value
/// may queue the write offline (flushed by a background task). Waiting here
/// keeps announce-then-fetch from racing it; it is instant when nothing is
/// pending. Not flushing in time is non-fatal: the write is locally durable,
/// the background task keeps retrying, and readers have retry loops.
async fn flush_after_write(handle: &RecordHandle, subkey: u32, timeout: Duration) {
    match handle.flush(timeout).await {
        Ok(true) => {}
        Ok(false) => {
            warn!(key = %handle.key(), subkey, "DHT write not fully flushed within timeout");
        }
        Err(e) => warn!(key = %handle.key(), subkey, "DHT flush failed: {e}"),
    }
}

#[async_trait]
impl DhtStore for DHTOperations {
    type OwnedRecord = OwnedDHTRecord;

    async fn create_record(&self) -> MarketResult<Self::OwnedRecord> {
        self.create_dht_record().await
    }

    fn record_key(record: &Self::OwnedRecord) -> RecordKey {
        record.key.clone()
    }

    async fn get_value(&self, key: &RecordKey) -> MarketResult<Option<Vec<u8>>> {
        self.get_value_at_subkey(key, 0, true).await
    }

    async fn set_value(&self, record: &Self::OwnedRecord, value: Vec<u8>) -> MarketResult<()> {
        self.set_value_at_subkey(record, 0, value).await
    }

    async fn get_subkey(&self, key: &RecordKey, subkey: u32) -> MarketResult<Option<Vec<u8>>> {
        self.get_value_at_subkey(key, subkey, true).await
    }

    async fn set_subkey(
        &self,
        record: &Self::OwnedRecord,
        subkey: u32,
        value: Vec<u8>,
    ) -> MarketResult<()> {
        self.set_value_at_subkey(record, subkey, value).await
    }

    async fn delete_record(&self, key: &RecordKey) -> MarketResult<()> {
        self.delete_dht_record(key).await
    }

    async fn watch_subkeys(
        &self,
        key: &RecordKey,
        subkeys: ValueSubkeyRangeSet,
    ) -> MarketResult<DhtWatch> {
        self.watch_dht_values(key, subkeys).await
    }
}

// Tests run against an offline (never attached) Veilid node: records are
// created, opened, written and watched in its local store, which exercises
// the real open/close and watch bookkeeping without a network.
#[cfg(test)]
mod tests;
