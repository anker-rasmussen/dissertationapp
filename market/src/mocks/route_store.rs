//! In-memory model of Veilid's route-spec store for route-handle tests.
//!
//! Models the semantics that matter for handle sharing (verified against
//! Veilid 0.5.8 `route_spec_store`):
//!
//! * importing a blob is idempotent and returns an id derived from the blob
//!   (Veilid hashes the route's public keys), with **no refcount**;
//! * releasing an id checks the remote cache first, removes the entry for
//!   every holder, and records it as a `dead_remote_routes` event;
//! * otherwise the release falls through to allocated (own) routes;
//! * a self-imported own route shares its allocated id.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Mutex;

use veilid_core::{RouteId, VeilidAPIError, VeilidAPIResult};

use crate::veilid::peer_routes::RouteStore;

/// Mock route store; see the module docs.
#[derive(Default)]
pub struct MockRouteStore {
    remote: Mutex<HashMap<RouteId, Vec<u8>>>,
    allocated: Mutex<HashSet<RouteId>>,
    dead_remote: Mutex<Vec<RouteId>>,
}

/// Deterministic id for a blob (stand-in for Veilid's key hash).
#[allow(clippy::expect_used)]
fn id_for_blob(blob: &[u8]) -> RouteId {
    let mut hasher = DefaultHasher::new();
    blob.hash(&mut hasher);
    let h = hasher.finish().to_le_bytes();
    let mut bytes = [0u8; 32];
    for (i, b) in bytes.iter_mut().enumerate() {
        *b = h[i % 8];
    }
    let encoded = data_encoding::BASE64URL_NOPAD.encode(&bytes);
    RouteId::try_from(format!("VLD0:{encoded}").as_str()).expect("valid RouteId")
}

#[allow(clippy::unwrap_used)]
impl MockRouteStore {
    /// Empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Allocate an own route whose blob is `blob` (like `new_private_route`).
    pub fn allocate(&self, blob: &[u8]) -> RouteId {
        let id = id_for_blob(blob);
        self.allocated.lock().unwrap().insert(id.clone());
        id
    }

    /// Whether `id` is currently in the remote cache.
    pub fn is_live(&self, id: &RouteId) -> bool {
        self.remote.lock().unwrap().contains_key(id)
    }

    /// Whether `id` is a still-allocated own route.
    pub fn is_allocated(&self, id: &RouteId) -> bool {
        self.allocated.lock().unwrap().contains(id)
    }

    /// Drain the `dead_remote_routes` events the store would have emitted.
    pub fn take_dead_remote(&self) -> Vec<RouteId> {
        std::mem::take(&mut *self.dead_remote.lock().unwrap())
    }
}

#[allow(clippy::unwrap_used)]
impl RouteStore for MockRouteStore {
    fn import_route(&self, blob: Vec<u8>) -> VeilidAPIResult<RouteId> {
        if blob.is_empty() {
            return Err(VeilidAPIError::generic("empty route blob"));
        }
        let id = id_for_blob(&blob);
        self.remote
            .lock()
            .unwrap()
            .entry(id.clone())
            .or_insert(blob);
        Ok(id)
    }

    fn release_route(&self, id: RouteId) -> VeilidAPIResult<()> {
        if self.remote.lock().unwrap().remove(&id).is_some() {
            self.dead_remote.lock().unwrap().push(id);
            return Ok(());
        }
        if self.allocated.lock().unwrap().remove(&id) {
            return Ok(());
        }
        Err(VeilidAPIError::invalid_argument(
            "release_private_route",
            "key",
            id,
        ))
    }
}
