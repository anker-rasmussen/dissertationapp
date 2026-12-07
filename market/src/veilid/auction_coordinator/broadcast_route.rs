//! Lifecycle of the coordinator's broadcast private route.
//!
//! The broadcast route is the node's one long-lived *own* route: its blob is
//! published in the master registry and it doubles as the MPC receive route
//! (`MpcRouteManager::use_existing_route` borrows it).  This type enforces
//! the one-active-route rule:
//!
//! * replacing the route (post-MPC unlinkability refresh) retires the old
//!   one and releases it with [`release_own_route`] straight away, unless an
//!   MPC session still borrows it;
//! * a borrowed route is *leased* per listing; when the listing's session is
//!   cleaned up (`MpcOrchestrator::cleanup_route_manager`) the lease ends
//!   and a retired route with no remaining lease is released then;
//! * a route Veilid reports in `dead_routes` is dropped (Veilid has already
//!   released the allocation) so the monitor allocates a replacement;
//! * a route reported only in `dead_remote_routes` lost just its self-import
//!   entry, which is restored without churning the route.
//!
//! There is deliberately no periodic refresh: Veilid tests and keeps alive
//! allocated routes itself and reports failures via `RouteChange`.

use std::collections::{HashMap, HashSet};

use tracing::{debug, info, warn};
use veilid_core::{RecordKey, RouteBlob, RouteId};

use crate::veilid::peer_routes::{release_own_route, self_import_own_route, RouteStore};

/// The coordinator's broadcast route plus the MPC leases on it.
#[derive(Debug, Default)]
pub struct BroadcastRoute {
    /// The route currently published in the registry.
    current: Option<RouteBlob>,
    /// Route lent to each listing's MPC session (one lease per listing).
    leases: HashMap<RecordKey, RouteId>,
    /// Superseded routes kept allocated only because they are still leased.
    retired: HashSet<RouteId>,
}

/// What a `RouteChange` meant for the broadcast route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteChangeOutcome {
    /// The broadcast route was not affected.
    Unaffected,
    /// Only the self-import entry vanished; it was re-imported.
    SelfImportRestored,
    /// The broadcast route died; a replacement must be allocated.
    Dead,
}

impl BroadcastRoute {
    /// Current route id, if one is allocated.
    pub fn id(&self) -> Option<&RouteId> {
        self.current.as_ref().map(|r| &r.route_id)
    }

    /// Current route blob, if one is allocated.
    pub fn blob(&self) -> Option<&[u8]> {
        self.current.as_ref().map(|r| r.blob.as_slice())
    }

    /// Whether a broadcast route is allocated.
    pub const fn is_some(&self) -> bool {
        self.current.is_some()
    }

    fn is_leased(&self, id: &RouteId) -> bool {
        self.leases.values().any(|leased| leased == id)
    }

    /// Release `id` now, or keep it as retired until its last lease ends.
    fn retire<S: RouteStore + ?Sized>(&mut self, store: &S, id: RouteId) {
        if self.is_leased(&id) {
            debug!(
                "Broadcast route {} still borrowed by MPC; release deferred",
                id
            );
            self.retired.insert(id);
            return;
        }
        match release_own_route(store, id.clone()) {
            Ok(()) => debug!("Released previous broadcast route {}", id),
            Err(e) => warn!("Failed to release previous broadcast route {}: {}", id, e),
        }
    }

    /// Install a freshly allocated route, retiring the previous one.
    pub fn replace<S: RouteStore + ?Sized>(&mut self, store: &S, new: RouteBlob) {
        if let Some(old) = self.current.replace(new) {
            self.retire(store, old.route_id);
        }
    }

    /// Lend the current route to `listing`'s MPC session.
    ///
    /// A previous lease for the same listing (an MPC retry) is superseded.
    pub fn lease<S: RouteStore + ?Sized>(
        &mut self,
        store: &S,
        listing: &RecordKey,
    ) -> Option<(RouteId, Vec<u8>)> {
        let current = self.current.clone()?;
        let previous = self
            .leases
            .insert(listing.clone(), current.route_id.clone());
        if let Some(previous) = previous {
            self.release_if_unleased(store, &previous);
        }
        Some((current.route_id, current.blob))
    }

    /// End the leases of sessions that are over (`is_active` returns false)
    /// and release retired routes that are no longer borrowed.
    pub fn end_leases<S, F>(&mut self, store: &S, is_active: F)
    where
        S: RouteStore + ?Sized,
        F: Fn(&RecordKey) -> bool,
    {
        let mut ended = Vec::new();
        self.leases.retain(|listing, id| {
            let keep = is_active(listing);
            if !keep {
                ended.push(id.clone());
            }
            keep
        });
        for id in ended {
            self.release_if_unleased(store, &id);
        }
    }

    fn release_if_unleased<S: RouteStore + ?Sized>(&mut self, store: &S, id: &RouteId) {
        if !self.is_leased(id) && self.retired.remove(id) {
            match release_own_route(store, id.clone()) {
                Ok(()) => info!("Released retired broadcast route {} after MPC", id),
                Err(e) => warn!("Failed to release retired broadcast route {}: {}", id, e),
            }
        }
    }

    /// Apply a `VeilidUpdate::RouteChange` to the broadcast route.
    pub fn handle_route_change<S: RouteStore + ?Sized>(
        &mut self,
        store: &S,
        dead: &[RouteId],
        dead_remote: &[RouteId],
    ) -> RouteChangeOutcome {
        // Dead retired routes are gone already; nothing left to release.
        self.retired.retain(|id| !dead.contains(id));

        let Some(current) = &self.current else {
            return RouteChangeOutcome::Unaffected;
        };
        if dead.contains(&current.route_id) {
            // Veilid already released the allocation; the stale
            // self-import entry expires from the remote cache on its own.
            info!("Broadcast route {} died; reallocating", current.route_id);
            self.current = None;
            return RouteChangeOutcome::Dead;
        }
        if dead_remote.contains(&current.route_id) {
            match self_import_own_route(store, &current.blob) {
                Ok(_) => debug!(
                    "Broadcast route {} reported in dead_remote_routes; re-self-imported",
                    current.route_id
                ),
                Err(e) => warn!("Failed to re-self-import broadcast route: {}", e),
            }
            return RouteChangeOutcome::SelfImportRestored;
        }
        RouteChangeOutcome::Unaffected
    }

    /// Release every route this slot owns (shutdown).  Returns how many
    /// releases succeeded.
    pub fn release_all<S: RouteStore + ?Sized>(&mut self, store: &S) -> usize {
        self.leases.clear();
        let ids = self
            .current
            .take()
            .map(|r| r.route_id)
            .into_iter()
            .chain(self.retired.drain());
        let mut released = 0;
        for id in ids.collect::<Vec<_>>() {
            match release_own_route(store, id.clone()) {
                Ok(()) => released += 1,
                Err(e) => warn!("Failed to release broadcast route {}: {}", id, e),
            }
        }
        released
    }
}

/// Whether the monitor should allocate a broadcast route this tick.
///
/// A missing route is always (re)allocated; the post-MPC unlinkability
/// refresh waits until no auction is running MPC.
pub const fn should_allocate(has_route: bool, refresh_pending: bool, mpc_active: bool) -> bool {
    !has_route || (refresh_pending && !mpc_active)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::{make_test_record_key, MockRouteStore};

    /// Allocate + self-import, like `allocate_own_route`.
    fn allocate(store: &MockRouteStore, n: u8) -> RouteBlob {
        let blob = vec![0xB0, n];
        let route_id = store.allocate(&blob);
        let _ = store.import_route(blob.clone()).unwrap();
        RouteBlob { route_id, blob }
    }

    fn held(store: &MockRouteStore, id: &RouteId) -> bool {
        store.is_allocated(id) || store.is_live(id)
    }

    #[test]
    fn refresh_cycles_keep_one_route_allocated() {
        let store = MockRouteStore::new();
        let mut slot = BroadcastRoute::default();
        let mut ids = Vec::new();
        for n in 0..10 {
            let route = allocate(&store, n);
            ids.push(route.route_id.clone());
            slot.replace(&store, route);
        }
        let (last, old) = ids.split_last().unwrap();
        assert_eq!(slot.id(), Some(last));
        assert!(store.is_allocated(last) && store.is_live(last));
        for id in old {
            assert!(!held(&store, id), "superseded route {id} leaked");
        }
    }

    #[test]
    fn borrowed_route_released_only_after_lease_ends() {
        let store = MockRouteStore::new();
        let mut slot = BroadcastRoute::default();
        let listing = make_test_record_key(1);

        let first = allocate(&store, 1);
        let first_id = first.route_id.clone();
        slot.replace(&store, first);
        let (leased, _) = slot.lease(&store, &listing).unwrap();
        assert_eq!(leased, first_id);

        // Unlinkability refresh while the session still borrows the route.
        slot.replace(&store, allocate(&store, 2));
        assert!(store.is_allocated(&first_id), "borrowed route released");

        // Session still alive: nothing released.
        slot.end_leases(&store, |_| true);
        assert!(store.is_allocated(&first_id));

        // cleanup_route_manager ran: lease ends, retired route released.
        slot.end_leases(&store, |_| false);
        assert!(!held(&store, &first_id));
        assert!(slot.id().is_some_and(|id| store.is_allocated(id)));
    }

    #[test]
    fn retry_lease_releases_superseded_retired_route() {
        let store = MockRouteStore::new();
        let mut slot = BroadcastRoute::default();
        let listing = make_test_record_key(2);

        let first = allocate(&store, 1);
        let first_id = first.route_id.clone();
        slot.replace(&store, first);
        let _ = slot.lease(&store, &listing).unwrap();
        slot.replace(&store, allocate(&store, 2));
        assert!(store.is_allocated(&first_id));

        // MPC retry for the same listing now borrows the new route.
        let _ = slot.lease(&store, &listing).unwrap();
        assert!(!held(&store, &first_id));
    }

    #[test]
    fn route_shared_by_two_sessions_waits_for_both() {
        let store = MockRouteStore::new();
        let mut slot = BroadcastRoute::default();
        let (a, b) = (make_test_record_key(3), make_test_record_key(4));

        let first = allocate(&store, 1);
        let first_id = first.route_id.clone();
        slot.replace(&store, first);
        let _ = slot.lease(&store, &a).unwrap();
        let _ = slot.lease(&store, &b).unwrap();
        slot.replace(&store, allocate(&store, 2));

        slot.end_leases(&store, |k| k == &b);
        assert!(store.is_allocated(&first_id));
        slot.end_leases(&store, |_| false);
        assert!(!held(&store, &first_id));
    }

    #[test]
    fn dead_route_triggers_reallocation() {
        let store = MockRouteStore::new();
        let mut slot = BroadcastRoute::default();
        let route = allocate(&store, 1);
        let id = route.route_id.clone();
        slot.replace(&store, route);

        let other = allocate(&store, 9).route_id;
        assert_eq!(
            slot.handle_route_change(&store, &[other], &[]),
            RouteChangeOutcome::Unaffected
        );
        assert!(!should_allocate(slot.is_some(), false, false));

        assert_eq!(
            slot.handle_route_change(&store, &[id], &[]),
            RouteChangeOutcome::Dead
        );
        assert!(!slot.is_some());
        // Reallocated even while MPC is running.
        assert!(should_allocate(slot.is_some(), false, true));
    }

    #[test]
    fn dead_self_import_is_restored_without_churn() {
        let store = MockRouteStore::new();
        let mut slot = BroadcastRoute::default();
        let route = allocate(&store, 1);
        let id = route.route_id.clone();
        slot.replace(&store, route);

        // Something released the shared self-import entry.
        store.release_route(id.clone()).unwrap();
        assert!(!store.is_live(&id));

        assert_eq!(
            slot.handle_route_change(&store, &[], std::slice::from_ref(&id)),
            RouteChangeOutcome::SelfImportRestored
        );
        assert_eq!(slot.id(), Some(&id));
        assert!(store.is_live(&id) && store.is_allocated(&id));
    }

    #[test]
    fn refresh_deferred_while_mpc_active() {
        assert!(should_allocate(false, false, false));
        assert!(should_allocate(true, true, false));
        assert!(!should_allocate(true, true, true));
        assert!(!should_allocate(true, false, false));
    }

    #[test]
    fn release_all_releases_current_and_retired() {
        let store = MockRouteStore::new();
        let mut slot = BroadcastRoute::default();
        let listing = make_test_record_key(5);
        let first = allocate(&store, 1);
        let first_id = first.route_id.clone();
        slot.replace(&store, first);
        let _ = slot.lease(&store, &listing).unwrap();
        let second = allocate(&store, 2);
        let second_id = second.route_id.clone();
        slot.replace(&store, second);

        assert_eq!(slot.release_all(&store), 2);
        assert!(!held(&store, &first_id) && !held(&store, &second_id));
        assert!(!slot.is_some());
    }
}
