//! Node-wide rules for Veilid private-route handles.
//!
//! # Why this module exists
//!
//! Veilid's remote-route cache is **shared by every component of the node and
//! has no reference count**:
//!
//! * `import_remote_private_route(blob)` is idempotent.  The returned
//!   [`RouteId`] is a hash of the route's public keys, so importing the same
//!   blob from the coordinator, the MPC route manager and the tunnel proxy all
//!   yields the *same* id, and a re-import only touches the existing cache
//!   entry (`RouteSpecStoreCache::add_remote_route`).
//! * `release_private_route(id)` on an imported id removes that single shared
//!   entry for everyone and queues a `VeilidUpdate::RouteChange` with the id
//!   in `dead_remote_routes`.
//!
//! A peer's MPC route is normally its broadcast route (see
//! `MpcRouteManager::use_existing_route`), so a one-shot
//! "import → `app_call` → release" broadcast on the coordinator used to tear
//! down the very handle the MPC tunnel was sending on: tunnel sends failed
//! with "could not get remote private route" until a re-import, and every
//! release fanned out a `dead_remote_routes` event to all route managers and
//! tunnels.
//!
//! # The invariant
//!
//! **Imported (remote) routes are never released by the market.**  Leaking
//! the handle is bounded and safe: a `RouteId` owns no resources, the cache
//! is an LRU capped at 1024 entries, and an entry that goes unused for
//! `REMOTE_PRIVATE_ROUTE_CACHE_EXPIRY` (5 min) expires on its own; a later
//! import of the same blob simply revives it.
//!
//! **Own (allocated) routes are released with [`release_own_route`].**  Our
//! own routes are self-imported after allocation (see [`allocate_own_route`]),
//! which puts an entry with the *same* id into the remote cache.
//! `RouteSpecStore::release_route` checks the remote cache first, so a single
//! `release_private_route` only drops the self-import and leaks the
//! allocated route (Veilid keeps testing and keeping it alive).  The helper
//! releases both.
//!
//! The raw `VeilidAPI` methods are listed in `clippy.toml`
//! (`disallowed-methods`); this module is the only place allowed to call them.

use std::future::Future;

use tracing::{debug, warn};
use veilid_core::{PrivateSpec, RouteBlob, RouteId, VeilidAPI, VeilidAPIResult};

use crate::error::{MarketError, MarketResult};

/// The two Veilid route-store operations whose semantics this module guards.
///
/// Implemented by [`VeilidAPI`] and by `crate::mocks::MockRouteStore`, which
/// models Veilid's idempotent-import / no-refcount behaviour for unit tests
/// (an offline Veilid instance cannot decode or allocate real route blobs).
pub trait RouteStore {
    /// Import a route blob; same blob → same id, no refcount.
    fn import_route(&self, blob: Vec<u8>) -> VeilidAPIResult<RouteId>;
    /// Release an id; for an imported id this removes it node-wide.
    fn release_route(&self, id: RouteId) -> VeilidAPIResult<()>;
}

#[allow(clippy::disallowed_methods)]
impl RouteStore for VeilidAPI {
    fn import_route(&self, blob: Vec<u8>) -> VeilidAPIResult<RouteId> {
        self.import_remote_private_route(blob)
    }

    fn release_route(&self, id: RouteId) -> VeilidAPIResult<()> {
        self.release_private_route(id)
    }
}

/// Import (or refresh) a peer's route blob and return its shared handle.
///
/// The returned [`RouteId`] is shared with every other component that
/// imported the same blob; callers must **not** release it (see the module
/// docs).  Calling this again with the same blob is the correct way to
/// refresh the cache entry or recover from a `dead_remote_routes` event.
pub fn import_peer_route<S: RouteStore + ?Sized>(
    store: &S,
    blob: Vec<u8>,
) -> VeilidAPIResult<RouteId> {
    store.import_route(blob)
}

/// Release one of our own allocated routes, including its self-import.
///
/// Must only be called with an id returned by [`allocate_own_route`] (or
/// `new_*_private_route`), never with an imported peer route.
pub fn release_own_route<S: RouteStore + ?Sized>(store: &S, id: RouteId) -> VeilidAPIResult<()> {
    // First call: drops the self-import entry if it is still cached,
    // otherwise releases the allocation directly.
    let first = store.release_route(id.clone());
    // Second call: releases the allocation once the self-import is gone.
    // Fails harmlessly ("invalid argument") if the first call already did it.
    let second = store.release_route(id);
    match (first, second) {
        (Err(e), Err(_)) => Err(e),
        _ => Ok(()),
    }
}

/// Allocate a private route for this node and self-import its blob.
///
/// The self-import is required for deliverability (without it only one of N
/// created routes reliably receives traffic).  Release with
/// [`release_own_route`].
pub async fn allocate_own_route(api: &VeilidAPI, spec: PrivateSpec) -> MarketResult<RouteBlob> {
    let route_blob = api
        .new_custom_private_route(spec)
        .await
        .map_err(|e| MarketError::Network(format!("Failed to create route: {e}")))?;
    let _ = self_import_own_route(api, &route_blob.blob)?;
    Ok(route_blob)
}

/// (Re-)self-import one of our own route blobs.
///
/// Used after allocation and when our own id shows up in
/// `dead_remote_routes` (only the self-import entry vanished; the
/// allocation itself is still alive).
pub fn self_import_own_route<S: RouteStore + ?Sized>(
    store: &S,
    blob: &[u8],
) -> MarketResult<RouteId> {
    store
        .import_route(blob.to_vec())
        .map_err(|e| MarketError::Network(format!("Failed to self-import own route: {e}")))
}

/// Deliver one message to each peer route blob, without releasing anything.
///
/// `send` performs the actual `app_call` on the imported handle.  Returns
/// the node ids that acknowledged delivery.  Imported handles stay in the
/// shared cache so concurrent users of the same peer route (the MPC tunnel,
/// another broadcast) are unaffected.
pub async fn send_via_peer_routes<S, F, Fut, T>(
    store: &S,
    peer_route_blobs: &[(String, Vec<u8>)],
    label: &str,
    mut send: F,
) -> Vec<String>
where
    S: RouteStore + Sync + ?Sized,
    F: FnMut(RouteId) -> Fut + Send,
    Fut: Future<Output = VeilidAPIResult<T>> + Send,
{
    let mut delivered = Vec::new();
    for (node_id, blob) in peer_route_blobs {
        let route_id = match import_peer_route(store, blob.clone()) {
            Ok(id) => id,
            Err(e) => {
                debug!("Failed to import route for {} ({}): {}", node_id, label, e);
                continue;
            }
        };
        match send(route_id).await {
            Ok(_) => {
                debug!("Sent {} to peer {}", label, node_id);
                delivered.push(node_id.clone());
            }
            Err(e) => warn!("Failed to send {} to {}: {}", label, node_id, e),
        }
    }
    delivered
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::MockRouteStore;

    fn blobs(n: u8) -> Vec<(String, Vec<u8>)> {
        (0..n)
            .map(|i| (format!("node-{i}"), vec![0xB0, i]))
            .collect()
    }

    #[test]
    fn mock_models_veilid_import_semantics() {
        let store = MockRouteStore::new();
        let a = store.import_route(vec![1, 2, 3]).unwrap();
        let b = store.import_route(vec![1, 2, 3]).unwrap();
        assert_eq!(a, b, "same blob must yield the same id (no fresh ids)");
        assert_ne!(a, store.import_route(vec![9]).unwrap());
        // No refcount: one release kills the id for every importer.
        store.release_route(a.clone()).unwrap();
        assert!(!store.is_live(&b));
        assert_eq!(store.take_dead_remote(), vec![a.clone()]);
        assert!(store.release_route(a).is_err());
    }

    #[tokio::test]
    async fn broadcast_keeps_tunnel_route_alive() {
        let store = MockRouteStore::new();
        let peers = blobs(3);
        // The MPC tunnel imported peer 1's route and is sending on it.
        let tunnel_route = import_peer_route(&store, peers[1].1.clone()).unwrap();

        let delivered = send_via_peer_routes(&store, &peers, "test", |id| {
            let live = store.is_live(&id);
            async move {
                if live {
                    Ok(())
                } else {
                    Err(veilid_core::VeilidAPIError::generic("dead"))
                }
            }
        })
        .await;

        assert_eq!(delivered.len(), 3);
        assert!(
            store.is_live(&tunnel_route),
            "broadcast must not release shared handles"
        );
        assert!(store.take_dead_remote().is_empty(), "no RouteChange churn");
    }

    #[test]
    fn old_import_release_pattern_breaks_the_tunnel() {
        // Regression model of the pre-fix broadcast loop.
        let store = MockRouteStore::new();
        let tunnel_route = import_peer_route(&store, vec![7]).unwrap();
        let id = store.import_route(vec![7]).unwrap();
        store.release_route(id).unwrap();
        assert!(!store.is_live(&tunnel_route));
    }

    #[test]
    fn release_own_route_releases_allocation_and_self_import() {
        let store = MockRouteStore::new();
        let own = store.allocate(&[42]);
        let self_imported = self_import_own_route(&store, &[42]).unwrap();
        assert_eq!(own, self_imported, "self-import shares the allocated id");

        // A single raw release only drops the self-import (Veilid checks
        // the remote cache first) and leaks the allocation.
        let leak = MockRouteStore::new();
        let leaked = leak.allocate(&[42]);
        let _ = self_import_own_route(&leak, &[42]).unwrap();
        leak.release_route(leaked.clone()).unwrap();
        assert!(leak.is_allocated(&leaked));

        release_own_route(&store, own.clone()).unwrap();
        assert!(!store.is_allocated(&own));
        assert!(!store.is_live(&own));
    }

    #[test]
    fn release_own_route_without_self_import() {
        let store = MockRouteStore::new();
        let own = store.allocate(&[5]);
        release_own_route(&store, own.clone()).unwrap();
        assert!(!store.is_allocated(&own));
        assert!(release_own_route(&store, own).is_err());
    }
}
