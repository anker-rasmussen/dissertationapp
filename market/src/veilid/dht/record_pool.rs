//! Node-wide pool of open DHT records.
//!
//! Veilid's `open_dht_record` / `close_dht_record` are not reference counted:
//! one close ends the record for every task on the node, and AppCall handlers
//! run concurrently. [`RecordPool`] makes the open state explicit instead of
//! serializing every open..close span behind a process-wide lease:
//!
//! - a record is opened once and shared by all concurrent users; each holds a
//!   [`RecordHandle`] (a reference), and the record is closed when the last
//!   handle is released (or by [`RecordPool::close_all`] at shutdown);
//! - asking for write access on a record that is open read-only re-opens it in
//!   place, which since Veilid 0.5.8 keeps its active watches. Write access is
//!   never downgraded while the record is open;
//! - writes pass the handle's writer explicitly ([`SetDHTValueOptions::writer`]),
//!   so a re-open with another default writer cannot change who signs an
//!   in-flight write;
//! - [`RecordHandle::lock_writes`] serializes read-modify-write cycles on one
//!   record, which sharing the open record no longer does by accident.
//!
//! Slots are keyed by the record's opaque key, as Veilid keys its open records.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::OwnedMutexGuard;
use tracing::{debug, warn};
use veilid_core::{
    DHTSchema, KeyPair, OpaqueRecordKey, OpenDHTRecordOptions, RecordKey, RoutingContext,
    SetDHTValueOptions, ValueData, ValueSubkeyRangeSet, VeilidAPI, VeilidAPIResult,
    CRYPTO_KIND_VLD0,
};

/// Open options for records we only read.
///
/// Since Veilid 0.5.8, re-opening a record already held locally queues a
/// background check that the network still carries it ("rehydration"). That
/// is the owner's job; a reader would just generate redundant traffic.
#[must_use]
pub const fn read_only_open_options() -> Option<OpenDHTRecordOptions> {
    Some(OpenDHTRecordOptions {
        rehydrate: Some(false),
    })
}

/// Pool of open DHT records for one Veilid node. Cheap to clone.
#[derive(Clone)]
pub struct RecordPool {
    inner: Arc<PoolInner>,
}

struct PoolInner {
    api: VeilidAPI,
    slots: Mutex<HashMap<OpaqueRecordKey, Arc<Slot>>>,
}

#[derive(Default)]
struct Slot {
    /// Serializes open, re-open and close of this record. Every transition of
    /// `refs` away from zero happens under it, so a close that finds no
    /// references cannot race a new user.
    transition: Arc<tokio::sync::Mutex<()>>,
    /// Serializes writers (see [`RecordHandle::lock_writes`]).
    writes: Arc<tokio::sync::Mutex<()>>,
    state: Mutex<SlotState>,
}

#[derive(Default)]
struct SlotState {
    refs: usize,
    /// Key the record is open under (`None` while closed).
    open: Option<RecordKey>,
    /// Default writer the record is currently open with.
    writer: Option<KeyPair>,
    /// Removed from the pool; a user that raced the removal must look up again.
    retired: bool,
}

impl RecordPool {
    /// A pool for `api`. Use one pool per node: two pools on one node close
    /// records under each other (see [`crate::veilid::dht::DHTOperations::new`]).
    pub fn new(api: VeilidAPI) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                api,
                slots: Mutex::new(HashMap::new()),
            }),
        }
    }

    pub(crate) fn api(&self) -> &VeilidAPI {
        &self.inner.api
    }

    fn routing_context(&self) -> VeilidAPIResult<RoutingContext> {
        self.inner.api.routing_context()
    }

    /// Number of records currently open through this pool.
    pub fn open_count(&self) -> usize {
        self.inner
            .slots
            .lock()
            .values()
            .filter(|slot| slot.state.lock().open.is_some())
            .count()
    }

    /// Whether `key` is currently open through this pool.
    pub fn is_open(&self, key: &RecordKey) -> bool {
        self.inner
            .slots
            .lock()
            .get(&key.opaque())
            .is_some_and(|slot| slot.state.lock().open.is_some())
    }

    /// Create a new VLD0 record (left open) and return a writable handle.
    ///
    /// With `owner: None` Veilid generates the owner keypair.
    pub async fn create(
        &self,
        schema: DHTSchema,
        owner: Option<KeyPair>,
    ) -> VeilidAPIResult<RecordHandle> {
        let descriptor = self
            .routing_context()?
            .create_dht_record(CRYPTO_KIND_VLD0, schema, owner)
            .await?;
        let key = descriptor.key();
        let writer = descriptor.owner_keypair();
        let (slot, _transition) = self.lock_live_slot(&key).await;
        {
            let mut state = slot.state.lock();
            state.open = Some(key.clone());
            state.writer.clone_from(&writer);
            state.refs += 1;
        }
        Ok(RecordHandle::new(self.clone(), slot, key, writer))
    }

    /// Open `key` for reading (no network rehydration), or share it if open.
    pub async fn open_read(&self, key: &RecordKey) -> VeilidAPIResult<RecordHandle> {
        self.acquire(key, None).await
    }

    /// Open `key` with `writer` as default writer, or share it if it is open
    /// with that writer already. A record open with another (or no) writer is
    /// re-opened in place, keeping its watches.
    pub async fn open_write(
        &self,
        key: &RecordKey,
        writer: KeyPair,
    ) -> VeilidAPIResult<RecordHandle> {
        self.acquire(key, Some(writer)).await
    }

    async fn acquire(
        &self,
        key: &RecordKey,
        writer: Option<KeyPair>,
    ) -> VeilidAPIResult<RecordHandle> {
        let (slot, _transition) = self.lock_live_slot(key).await;
        let (was_open, current_writer) = {
            let state = slot.state.lock();
            (state.open.is_some(), state.writer.clone())
        };
        let needs_open = !was_open
            || writer
                .as_ref()
                .is_some_and(|w| current_writer.as_ref() != Some(w));
        if needs_open {
            let options = if writer.is_some() {
                None
            } else {
                read_only_open_options()
            };
            let opened = match self.routing_context() {
                Ok(rc) => rc
                    .open_dht_record(key.clone(), writer.clone(), options)
                    .await
                    .map(|_| ()),
                Err(e) => Err(e),
            };
            if let Err(e) = opened {
                if !was_open {
                    self.retire(key, &slot);
                }
                return Err(e);
            }
            let mut state = slot.state.lock();
            state.open = Some(key.clone());
            if writer.is_some() {
                state.writer.clone_from(&writer);
            }
        }
        slot.state.lock().refs += 1;
        Ok(RecordHandle::new(self.clone(), slot, key.clone(), writer))
    }

    /// Delete `key` from the local store (Veilid closes it first if open).
    ///
    /// Remaining handles see Veilid's "record not open" errors afterwards, as
    /// they would after a raw delete.
    pub async fn delete(&self, key: &RecordKey) -> VeilidAPIResult<()> {
        let (slot, _transition) = self.lock_live_slot(key).await;
        let refs = slot.state.lock().refs;
        if refs > 0 {
            warn!(key = %key, refs, "Deleting a DHT record that is still in use");
        }
        let result = match self.routing_context() {
            Ok(rc) => rc.delete_dht_record(key.clone()).await,
            Err(e) => Err(e),
        };
        self.retire(key, &slot);
        result
    }

    /// Close every record this pool holds open, whatever its references.
    ///
    /// For node shutdown; handles still alive afterwards fail like any handle
    /// to a closed record. Returns how many records were closed.
    pub async fn close_all(&self) -> usize {
        let slots: Vec<Arc<Slot>> = self.inner.slots.lock().values().cloned().collect();
        let mut closed = 0;
        for slot in slots {
            let _transition = Arc::clone(&slot.transition).lock_owned().await;
            let open = {
                let state = slot.state.lock();
                if state.retired {
                    continue;
                }
                state.open.clone()
            };
            if let Some(key) = open {
                self.close_record(&key).await;
                self.retire(&key, &slot);
                closed += 1;
            }
        }
        closed
    }

    /// The live slot for `key` with its transition lock held.
    async fn lock_live_slot(&self, key: &RecordKey) -> (Arc<Slot>, OwnedMutexGuard<()>) {
        let opaque = key.opaque();
        loop {
            let slot = Arc::clone(self.inner.slots.lock().entry(opaque.clone()).or_default());
            let guard = Arc::clone(&slot.transition).lock_owned().await;
            if !slot.state.lock().retired {
                return (slot, guard);
            }
        }
    }

    /// Mark `slot` closed and drop it from the pool. Call with its transition lock held.
    fn retire(&self, key: &RecordKey, slot: &Arc<Slot>) {
        {
            let mut state = slot.state.lock();
            state.open = None;
            state.writer = None;
            state.retired = true;
        }
        let opaque = key.opaque();
        let mut slots = self.inner.slots.lock();
        if slots
            .get(&opaque)
            .is_some_and(|current| Arc::ptr_eq(current, slot))
        {
            slots.remove(&opaque);
        }
    }

    async fn close_record(&self, key: &RecordKey) {
        match self.routing_context() {
            Ok(rc) => {
                if let Err(e) = rc.close_dht_record(key.clone()).await {
                    debug!(key = %key, "close_dht_record failed: {e}");
                }
            }
            Err(e) => debug!(key = %key, "no routing context to close record: {e}"),
        }
    }

    /// Close the record unless someone re-acquired it since its last release.
    async fn close_if_idle(&self, slot: Arc<Slot>) {
        let _transition = Arc::clone(&slot.transition).lock_owned().await;
        let open = {
            let state = slot.state.lock();
            if state.refs > 0 || state.retired {
                return;
            }
            state.open.clone()
        };
        if let Some(key) = open {
            self.close_record(&key).await;
            self.retire(&key, &slot);
        }
    }

    /// Drop one reference; true if it was the last.
    fn release_ref(slot: &Slot) -> bool {
        let mut state = slot.state.lock();
        state.refs = state.refs.saturating_sub(1);
        state.refs == 0
    }
}

/// A reference to an open DHT record. The record stays open while any handle
/// to it is alive.
///
/// Prefer [`RecordHandle::release`], which closes the record before
/// returning when this was the last reference; dropping a handle does the same
/// on a spawned task (or, outside a Tokio runtime, leaves the record to
/// [`RecordPool::close_all`]).
pub struct RecordHandle {
    pool: RecordPool,
    slot: Arc<Slot>,
    key: RecordKey,
    writer: Option<KeyPair>,
    released: bool,
}

impl std::fmt::Debug for RecordHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordHandle")
            .field("key", &self.key)
            .field("writable", &self.writer.is_some())
            .finish_non_exhaustive()
    }
}

impl RecordHandle {
    const fn new(
        pool: RecordPool,
        slot: Arc<Slot>,
        key: RecordKey,
        writer: Option<KeyPair>,
    ) -> Self {
        Self {
            pool,
            slot,
            key,
            writer,
            released: false,
        }
    }

    pub const fn key(&self) -> &RecordKey {
        &self.key
    }

    /// Writer this handle signs with (`None` for read-only handles).
    pub const fn writer(&self) -> Option<&KeyPair> {
        self.writer.as_ref()
    }

    /// Read a subkey; `force_refresh` asks the network for a newer value,
    /// otherwise the local copy is returned when there is one.
    pub async fn get(
        &self,
        subkey: u32,
        force_refresh: bool,
    ) -> VeilidAPIResult<Option<ValueData>> {
        self.pool
            .routing_context()?
            .get_dht_value(self.key.clone(), subkey, force_refresh)
            .await
    }

    /// Write a subkey, signed by this handle's writer.
    ///
    /// Returns `Some(value)` when the network kept a different value (see
    /// `RoutingContext::set_dht_value`). Errors on a read-only handle.
    pub async fn set(&self, subkey: u32, data: Vec<u8>) -> VeilidAPIResult<Option<ValueData>> {
        let Some(writer) = self.writer.clone() else {
            return Err(veilid_core::VeilidAPIError::generic(format!(
                "record {} was opened read-only",
                self.key
            )));
        };
        self.pool
            .routing_context()?
            .set_dht_value(
                self.key.clone(),
                subkey,
                data,
                Some(SetDHTValueOptions {
                    writer: Some(writer),
                    ..Default::default()
                }),
            )
            .await
    }

    /// Exclusive write access to this record among the node's tasks. Hold it
    /// across a read-modify-write cycle.
    pub async fn lock_writes(&self) -> OwnedMutexGuard<()> {
        Arc::clone(&self.slot.writes).lock_owned().await
    }

    /// Wait up to `timeout` for offline writes to reach the network.
    pub async fn flush(&self, timeout: Duration) -> VeilidAPIResult<bool> {
        self.pool
            .routing_context()?
            .flush_dht_record(self.key.clone(), Some(timeout))
            .await
    }

    /// Watch `subkeys` (replacing the record's watch, which keeps this handle's
    /// record open). Returns whether a watch is active.
    pub async fn watch(&self, subkeys: ValueSubkeyRangeSet) -> VeilidAPIResult<bool> {
        self.pool
            .routing_context()?
            .watch_dht_values(self.key.clone(), Some(subkeys), None, None)
            .await
    }

    /// Release this reference, closing the record if it was the last one.
    pub async fn release(mut self) {
        self.released = true;
        if RecordPool::release_ref(&self.slot) {
            self.pool.close_if_idle(Arc::clone(&self.slot)).await;
        }
    }
}

impl Clone for RecordHandle {
    fn clone(&self) -> Self {
        // A live handle keeps refs >= 1, so no close can be in progress.
        self.slot.state.lock().refs += 1;
        Self::new(
            self.pool.clone(),
            Arc::clone(&self.slot),
            self.key.clone(),
            self.writer.clone(),
        )
    }
}

impl Drop for RecordHandle {
    fn drop(&mut self) {
        if self.released || !RecordPool::release_ref(&self.slot) {
            return;
        }
        let pool = self.pool.clone();
        let slot = Arc::clone(&self.slot);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move { pool.close_if_idle(slot).await });
        } else {
            debug!(key = %self.key, "no runtime to close record; left for close_all");
        }
    }
}
