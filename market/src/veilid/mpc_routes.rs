use ed25519_dalek::SigningKey;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};
use tracing::{debug, info, warn};
use veilid_core::{
    KeyPair, PrivateSpec, PublicKey, RecordKey, RouteBlob, RouteId, Sequencing, Stability, Target,
    VeilidAPI, CRYPTO_KIND_VLD0,
};

use super::bid_announcement::{validate_timestamp, AuctionMessage, MpcRouteEntry, SignedEnvelope};
use super::dht::{DHTOperations, OwnedDHTRecord};
use super::peer_routes::{
    allocate_own_route, import_peer_route, release_own_route, self_import_own_route,
    send_via_peer_routes,
};
use super::routing::RoutingContexts;
use crate::config::{bid_subkeys, now_unix};
use crate::error::{MarketError, MarketResult};

/// Manages Veilid private route lifecycle for MPC parties.
///
/// Each auction participant creates a private route for receiving MPC tunnel traffic,
/// exchanges route blobs with peers, and tracks readiness signals. Routes are
/// self-imported after creation (required by Veilid for deliverability) and
/// re-imported before tunnel proxy use to refresh the 5-minute expiry timer.
///
/// `Clone` exists only for [`Self::snapshot`]; clones share the route and
/// readiness maps but carry a frozen copy of the own-route fields.
#[derive(Clone)]
pub struct MpcRouteManager {
    api: VeilidAPI,
    /// Shared routing contexts; broadcasts use [`RoutingContexts::control`].
    routing: RoutingContexts,
    party_id: usize,
    my_route_id: Option<RouteId>,
    my_route_blob: Option<RouteBlob>, // Route blob for sharing with other parties
    /// When true, `my_route_id` is the broadcast route borrowed from the
    /// coordinator.  Must NOT be released by this manager; the coordinator
    /// owns its lifecycle.
    borrowed_route: bool,
    pub(crate) received_routes: Arc<Mutex<HashMap<PublicKey, RouteId>>>,
    /// Raw route blobs keyed by party pubkey, kept for re-import to refresh
    /// the 5-minute expiry timer before tunnel proxy use.
    pub(crate) received_blobs: Arc<Mutex<HashMap<PublicKey, Vec<u8>>>>,
    /// Maps party pubkey → (num_parties, timestamp) for recency filtering.
    pub(crate) ready_parties: Arc<Mutex<HashMap<PublicKey, (u32, u64)>>>,
    /// Notifies the coordination loops in `mpc_orchestrator.rs`
    /// (`collect_party_routes`, `run_readiness_barrier`) immediately when a
    /// new route announcement or ready signal is recorded, instead of making
    /// them wait out the full 1s poll tick.  Loops `select!` on this alongside
    /// a periodic tick that drives the existing rebroadcast/DHT-fallback
    /// cadence, so a missed notification (an inherent possibility with
    /// `notify_one` if no one is waiting yet) only costs one extra second,
    /// never correctness.
    event_notify: Arc<Notify>,
    /// Expected Ed25519 signer per party (from the MPC-input BidIndex), used
    /// to authenticate `MpcReady` acks.
    party_signers: HashMap<PublicKey, [u8; 32]>,
}

/// Validate an `MpcReady` ack returned by `target` for `listing_key`.
///
/// The ack must be a `SignedEnvelope` from the target's expected signing
/// key, carrying an `MpcReady` for the same listing and party with a fresh
/// timestamp.  Returns the responder's own `(num_parties, timestamp)`.
/// Anything else (bare `[0x01]` ACK, unsigned/forged ack, mismatched
/// identity) yields `None` and is simply not registered.
pub(crate) fn parse_ready_ack(
    response: &[u8],
    listing_key: &RecordKey,
    target: &PublicKey,
    expected_signer: Option<&[u8; 32]>,
    now: u64,
) -> Option<(u32, u64)> {
    let expected_signer = expected_signer?;
    let (payload, signer) = SignedEnvelope::verify_and_unwrap(response).ok()?;
    if &signer != expected_signer {
        return None;
    }
    match AuctionMessage::from_bytes(&payload).ok()? {
        AuctionMessage::MpcReady {
            listing_key: ack_listing,
            party_pubkey,
            num_parties,
            timestamp,
        } if &ack_listing == listing_key
            && &party_pubkey == target
            && validate_timestamp(timestamp, now) =>
        {
            Some((num_parties, timestamp))
        }
        _ => None,
    }
}

impl MpcRouteManager {
    /// Create a new route manager for the given party.
    pub fn new(api: VeilidAPI, routing: RoutingContexts, party_id: usize) -> Self {
        Self {
            api,
            routing,
            party_id,
            my_route_id: None,
            my_route_blob: None,
            borrowed_route: false,
            received_routes: Arc::new(Mutex::new(HashMap::new())),
            received_blobs: Arc::new(Mutex::new(HashMap::new())),
            ready_parties: Arc::new(Mutex::new(HashMap::new())),
            event_notify: Arc::new(Notify::new()),
            party_signers: HashMap::new(),
        }
    }

    /// Set the expected signing key per party (used to authenticate acks).
    ///
    /// Its keys are this node's party set for the session (the MPC-input
    /// BidIndex); see [`Self::is_party`].
    pub fn set_party_signers(&mut self, signers: HashMap<PublicKey, [u8; 32]>) {
        self.party_signers = signers;
    }

    /// Whether `pubkey` is in this node's party set for the session.
    ///
    /// Before the set is known (signals buffered or registered ahead of
    /// route exchange) every authenticated party counts.
    pub fn is_party(&self, pubkey: &PublicKey) -> bool {
        self.party_signers.is_empty() || self.party_signers.contains_key(pubkey)
    }

    /// Our own registered party count, i.e. `Some` once we entered the
    /// readiness barrier for this listing.
    pub async fn own_ready(&self, my_pubkey: &PublicKey) -> Option<u32> {
        self.ready_parties
            .lock()
            .await
            .get(my_pubkey)
            .map(|(count, _)| *count)
    }

    /// Clone the shared notifier fired on new route announcements / ready
    /// signals.  Callers `select!` on this alongside a periodic tick to
    /// react immediately without losing the existing tick-driven cadence
    /// (see `event_notify` field docs).
    pub fn event_notify(&self) -> Arc<Notify> {
        self.event_notify.clone()
    }

    /// Detached copy for network sends (route announcements, `MpcReady`).
    ///
    /// Peers' dispatch of our messages needs *their* route-manager lock, and
    /// our incoming handlers need ours; holding ours across an `app_call`
    /// round-trip therefore stalls both nodes until the RPC timeout.  Take a
    /// snapshot under the lock, drop the lock, then send.  The snapshot
    /// shares the received-route / ready maps, so acks it registers are
    /// visible to the real manager; it must not be used to create, refresh
    /// or release the own route.
    #[must_use]
    pub fn snapshot(&self) -> Self {
        self.clone()
    }

    /// Create a private route for this party
    pub async fn create_route(&mut self) -> MarketResult<RouteId> {
        if let Some(route) = &self.my_route_id {
            return Ok(route.clone());
        }

        // Create a private route for receiving MPC traffic.
        // LowLatency: less restrictive relay selection in small devnets
        // (Reliable constrains which nodes can serve as hops).
        // Allocates and self-imports (required for deliverability).
        let route_blob = allocate_own_route(
            &self.api,
            PrivateSpec {
                crypto_kinds: vec![CRYPTO_KIND_VLD0],
                stability: Stability::LowLatency,
                sequencing: Sequencing::PreferOrdered,
                ..Default::default()
            },
        )
        .await?;

        let route_id = route_blob.route_id.clone();

        info!(
            "Created Veilid route for MPC Party {}: {}",
            self.party_id, route_id
        );

        self.my_route_id = Some(route_id.clone());
        self.my_route_blob = Some(route_blob);
        Ok(route_id)
    }

    /// Reuse an existing route (e.g., the broadcast route) for MPC traffic.
    ///
    /// The broadcast route is maintained by the coordinator's keepalive task,
    /// so it stays alive much longer than a freshly created MPC route.
    /// Marked as borrowed so `reset_routes` / `refresh_own_route` won't
    /// release it (the coordinator owns its lifecycle).
    pub fn use_existing_route(&mut self, route_id: RouteId, blob: Vec<u8>) {
        info!(
            "Using existing (broadcast) route for MPC Party {}: {}",
            self.party_id, route_id
        );
        self.my_route_id = Some(route_id.clone());
        self.my_route_blob = Some(RouteBlob { route_id, blob });
        self.borrowed_route = true;
    }

    /// Reset route state for a retry attempt.
    ///
    /// Clears stale route IDs, blobs, and own route so that the next
    /// `exchange_mpc_routes` call starts with fresh routes.  Ready signals
    /// are preserved to avoid losing signals from parties that already
    /// passed the barrier (see race condition comment in Phase 2).
    pub async fn reset_routes(&mut self) {
        if let Some(route_id) = self.my_route_id.take() {
            if !self.borrowed_route {
                let _ = release_own_route(&self.api, route_id);
            }
        }
        self.my_route_blob = None;
        self.borrowed_route = false;
        self.received_routes.lock().await.clear();
        self.received_blobs.lock().await.clear();
        info!(
            "Route manager reset for retry (ready signals preserved: {})",
            self.ready_parties.lock().await.len()
        );
    }

    /// Import each peer's route blob and send `data` via `app_call` for
    /// confirmed delivery.  Imported handles are shared node-wide (the tunnel
    /// may be sending on the same id) and are never released; see
    /// [`crate::veilid::peer_routes`].  Returns the number of successful sends.
    async fn broadcast_via_peer_routes(
        &self,
        data: &[u8],
        peer_route_blobs: &[(String, Vec<u8>)],
        label: &str,
    ) -> MarketResult<usize> {
        let routing_context = self.routing.control()?;

        let delivered = send_via_peer_routes(&self.api, peer_route_blobs, label, |route_id| {
            routing_context.app_call(Target::RouteId(route_id), data.to_vec())
        })
        .await;
        Ok(delivered.len())
    }

    /// Broadcast this party's route announcement to peers using their
    /// private route blobs (`Target::NodeId` requires unsafe routing, which
    /// bypasses Veilid's privacy guarantees).
    pub async fn broadcast_route_announcement(
        &self,
        listing_key: &RecordKey,
        my_pubkey: &PublicKey,
        peer_route_blobs: &[(String, Vec<u8>)],
        signing_key: &SigningKey,
    ) -> MarketResult<()> {
        let route_blob = self
            .my_route_blob
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Route not created yet".into()))?;

        let route_id = self
            .my_route_id
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Route ID not set (internal error)".into()))?;
        info!(
            "Broadcasting MPC route {} for party {}",
            route_id, my_pubkey
        );

        let announcement = AuctionMessage::mpc_route_announcement(
            listing_key.clone(),
            my_pubkey.clone(),
            route_blob.clone(),
            now_unix(),
        );

        let data = announcement.to_signed_bytes(signing_key)?;
        let sent = self
            .broadcast_via_peer_routes(&data, peer_route_blobs, "route announcement")
            .await?;
        debug!("Broadcasted route to {} peers", sent);
        Ok(())
    }

    /// Register a route announcement received from another party.
    ///
    /// Always re-imports the route blob so Veilid refreshes its internal
    /// relay state, which recovers from transient `dead_remote_routes` events
    /// that would otherwise leave a stale handle in `received_routes`.
    /// Returns `true` if this is a new or changed route, `false` if the same
    /// route was already registered (re-import only refreshed Veilid state).
    pub async fn register_route_announcement(
        &self,
        party_pubkey: PublicKey,
        route_blob: RouteBlob,
    ) -> MarketResult<bool> {
        // Remote route import goes through Veilid's LRU cache (not the
        // hop_cache for allocated routes) and is safe to call repeatedly.
        let imported_route = import_peer_route(&self.api, route_blob.blob.clone())
            .map_err(|e| MarketError::Network(format!("Failed to import remote route: {e}")))?;

        let mut routes = self.received_routes.lock().await;

        if let Some(existing) = routes.get(&party_pubkey) {
            if *existing == imported_route {
                return Ok(false);
            }
            info!(
                "Replacing route for party {} (old: {}, new: {})",
                party_pubkey, existing, imported_route
            );
        } else {
            info!(
                "Registered route for party {}: {}",
                party_pubkey, imported_route
            );
        }

        routes.insert(party_pubkey.clone(), imported_route);
        drop(routes);

        // Store the raw blob for later re-import (refreshes 5-min expiry timer)
        self.received_blobs
            .lock()
            .await
            .insert(party_pubkey, route_blob.blob);

        // Wake any coordination loop waiting on a new route announcement.
        self.event_notify.notify_one();

        Ok(true)
    }

    /// Re-import all stored route blobs to refresh Veilid's 5-minute
    /// LRU cache.  Call this right before creating the tunnel proxy
    /// to ensure routes are fresh.  Returns the number refreshed.
    ///
    /// Remote route import is idempotent (goes through Veilid's LRU
    /// cache, not the hop_cache for allocated routes).
    pub async fn refresh_routes(&self) -> usize {
        let snapshot: Vec<_> = {
            let blobs = self.received_blobs.lock().await;
            blobs
                .iter()
                .map(|(pk, b)| (pk.clone(), b.clone()))
                .collect()
        };
        let mut count = 0;
        let mut routes = self.received_routes.lock().await;
        for (pubkey, blob) in &snapshot {
            match import_peer_route(&self.api, blob.clone()) {
                Ok(new_route) => {
                    routes.insert(pubkey.clone(), new_route);
                    count += 1;
                }
                Err(e) => {
                    debug!("Failed to refresh route for party {}: {}", pubkey, e);
                }
            }
        }
        drop(routes);
        if count > 0 {
            debug!("Refreshed {} route handles", count);
        }
        count
    }

    /// Assemble party routes from received announcements
    /// Maps PublicKeys to party IDs based on sorted bidder order
    pub async fn assemble_party_routes(
        &self,
        sorted_bidders: &[PublicKey],
    ) -> MarketResult<HashMap<usize, RouteId>> {
        let routes_by_pubkey = self.received_routes.lock().await;
        let mut routes_by_party_id = HashMap::new();

        for (party_id, pubkey) in sorted_bidders.iter().enumerate() {
            if let Some(route) = routes_by_pubkey.get(pubkey) {
                routes_by_party_id.insert(party_id, route.clone());
                info!("Party {} ({}): has route {}", party_id, pubkey, route);
            } else {
                warn!("Missing route for Party {} ({})", party_id, pubkey);
            }
        }

        info!(
            "Assembled {} routes from {} bidders",
            routes_by_party_id.len(),
            sorted_bidders.len()
        );

        Ok(routes_by_party_id)
    }

    /// Assemble raw route blobs keyed by party ID.
    ///
    /// Used by `MpcTunnelProxy` to re-import routes on retry.
    pub async fn assemble_party_blobs(
        &self,
        sorted_bidders: &[PublicKey],
    ) -> HashMap<usize, Vec<u8>> {
        let blobs = self.received_blobs.lock().await;
        let mut result = HashMap::new();
        for (party_id, pubkey) in sorted_bidders.iter().enumerate() {
            if let Some(blob) = blobs.get(pubkey) {
                result.insert(party_id, blob.clone());
            }
        }
        result
    }

    /// Force-create a fresh route, replacing any existing one.
    /// Also updates `received_routes` so the new route is visible
    /// to `assemble_party_routes`.  Returns the new route blob for
    /// broadcasting to peers.
    pub async fn refresh_own_route(&mut self, my_pubkey: &PublicKey) -> MarketResult<RouteBlob> {
        // Release old route (but not if it's borrowed from the coordinator)
        if let Some(old) = self.my_route_id.take() {
            if !self.borrowed_route {
                let _ = release_own_route(&self.api, old);
            }
        }
        self.my_route_blob = None;
        self.borrowed_route = false;

        let new_id = self.create_route().await?;
        debug!("Refreshed own MPC route: {}", new_id);

        let blob = self
            .my_route_blob
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Route blob missing after create".into()))?
            .clone();

        // Update received_routes for self
        let mut routes = self.received_routes.lock().await;
        routes.insert(my_pubkey.clone(), new_id);
        drop(routes);

        // Update received_blobs for self
        self.received_blobs
            .lock()
            .await
            .insert(my_pubkey.clone(), blob.blob.clone());

        Ok(blob)
    }

    /// Get my route ID
    pub const fn get_my_route(&self) -> Option<&RouteId> {
        self.my_route_id.as_ref()
    }

    /// Get my route blob for sharing
    pub const fn get_my_route_blob(&self) -> Option<&RouteBlob> {
        self.my_route_blob.as_ref()
    }

    /// Broadcast an `MpcReady` signal to peers using their private route blobs.
    pub async fn broadcast_mpc_ready(
        &self,
        listing_key: &RecordKey,
        my_pubkey: &PublicKey,
        num_parties: u32,
        peer_route_blobs: &[(String, Vec<u8>)],
        signing_key: &SigningKey,
    ) -> MarketResult<()> {
        info!(
            "Broadcasting MpcReady for party {} on listing {} (num_parties={})",
            my_pubkey, listing_key, num_parties
        );

        let ready_msg = AuctionMessage::mpc_ready(
            listing_key.clone(),
            my_pubkey.clone(),
            num_parties,
            now_unix(),
        );
        let data = ready_msg.to_signed_bytes(signing_key)?;
        let sent = self
            .broadcast_via_peer_routes(&data, peer_route_blobs, "MpcReady")
            .await?;
        debug!("Broadcasted MpcReady to {} peers", sent);
        Ok(())
    }

    /// Send MpcReady directly via already-imported MPC routes using `app_call`
    /// for confirmed delivery.
    ///
    /// Unlike `broadcast_mpc_ready` which imports broadcast route blobs
    /// (potentially stale), this sends through the MPC routes collected
    /// during Phase 1 and are known-good since route collection
    /// succeeded.
    pub async fn send_ready_via_mpc_routes(
        &self,
        listing_key: &RecordKey,
        my_pubkey: &PublicKey,
        num_parties: u32,
        signing_key: &SigningKey,
    ) -> MarketResult<usize> {
        let ready_msg = AuctionMessage::mpc_ready(
            listing_key.clone(),
            my_pubkey.clone(),
            num_parties,
            now_unix(),
        );
        let data = ready_msg.to_signed_bytes(signing_key)?;

        let routing_context = self.routing.control()?;

        // Snapshot: never hold received_routes across app_call round-trips
        // (incoming route announcements need it).
        let routes: Vec<(PublicKey, RouteId)> = self
            .received_routes
            .lock()
            .await
            .iter()
            .filter(|(pubkey, _)| *pubkey != my_pubkey)
            .map(|(pubkey, route_id)| (pubkey.clone(), route_id.clone()))
            .collect();
        let mut sent = 0usize;
        for (pubkey, route_id) in &routes {
            match routing_context
                .app_call(Target::RouteId(route_id.clone()), data.clone())
                .await
            {
                Ok(response) => {
                    sent += 1;
                    // A signed ack carries the responder's OWN readiness
                    // (sent only once it accepted ours and is itself in the
                    // barrier), so a single round-trip registers both
                    // parties and a divergent party count trips the
                    // mismatch check.
                    if let Some((ack_np, ack_ts)) = parse_ready_ack(
                        &response,
                        listing_key,
                        pubkey,
                        self.party_signers.get(pubkey),
                        now_unix(),
                    ) {
                        if self.register_ready(pubkey.clone(), ack_np, ack_ts).await {
                            debug!("MpcReady ack: registered peer {} as ready", pubkey);
                        }
                    }
                }
                Err(e) => warn!("Failed to send MpcReady via MPC route to {}: {}", pubkey, e),
            }
        }
        Ok(sent)
    }

    /// Register a party as ready with their expected party count and timestamp.
    /// Returns `true` if the party was newly inserted.
    pub async fn register_ready(
        &self,
        party_pubkey: PublicKey,
        num_parties: u32,
        timestamp: u64,
    ) -> bool {
        let mut map = self.ready_parties.lock().await;
        let is_new = !map.contains_key(&party_pubkey);
        debug!(
            "register_ready: party={} num_parties={} ts={} is_new={} total_in_map={}",
            party_pubkey,
            num_parties,
            timestamp,
            is_new,
            map.len() + usize::from(is_new),
        );
        map.insert(party_pubkey, (num_parties, timestamp));
        drop(map);

        // Wake any coordination loop waiting on a new ready signal.
        if is_new {
            self.event_notify.notify_one();
        }
        is_new
    }

    /// Number of parties in our party set that have signalled readiness.
    pub async fn ready_count(&self) -> usize {
        self.ready_parties
            .lock()
            .await
            .keys()
            .filter(|party| self.is_party(party))
            .count()
    }

    /// Check if any party in our set disagrees on the expected party count.
    /// Returns `Some(their_count)` on first mismatch, `None` if all agree.
    ///
    /// Signals from outside our set are ignored: if our set misses a bidder,
    /// the members that did see it report a larger count, which is enough.
    pub async fn check_party_count_mismatch(&self, our_num_parties: u32) -> Option<u32> {
        self.ready_parties
            .lock()
            .await
            .iter()
            .find(|(party, (count, _))| self.is_party(party) && *count != our_num_parties)
            .map(|(_, (count, _))| *count)
    }

    /// Clear all ready signals. Used when a party count mismatch is detected
    /// so stale entries from previous attempts don't poison the next retry.
    pub async fn clear_ready(&self) {
        self.ready_parties.lock().await.clear();
    }

    /// Handle dead remote routes reported by `VeilidUpdate::RouteChange`.
    ///
    /// For each dead `RouteId`, finds which party pubkey maps to it in
    /// `received_routes`, removes the stale handle, re-imports from the
    /// stored blob in `received_blobs`, and inserts the fresh handle.
    /// Handle dead remote routes by re-importing their blobs.
    ///
    /// IMPORTANT: Does NOT call `release_private_route` before re-import.
    /// Releasing would invalidate the RouteId globally in Veilid's store,
    /// breaking any concurrent senders (e.g. the tunnel proxy) using the
    /// same RouteId.  Re-import is safe and idempotent since it refreshes
    /// the LRU cache entry without disrupting active senders.
    #[allow(clippy::significant_drop_tightening)]
    pub async fn handle_dead_remote_routes(&self, dead: &[RouteId]) {
        if dead.is_empty() {
            return;
        }

        let mut routes = self.received_routes.lock().await;
        let blobs = self.received_blobs.lock().await;

        for dead_route in dead {
            // Find which pubkey owns this dead route
            let pubkey = routes
                .iter()
                .find(|(_, rid)| *rid == dead_route)
                .map(|(pk, _)| pk.clone());

            let Some(pubkey) = pubkey else {
                continue;
            };

            // Re-import without releasing (idempotent for remote routes)
            if let Some(blob) = blobs.get(&pubkey) {
                match import_peer_route(&self.api, blob.clone()) {
                    Ok(new_route) => {
                        debug!(
                            "Re-imported dead remote route for party {}: {}",
                            pubkey, new_route
                        );
                        routes.insert(pubkey, new_route);
                    }
                    Err(e) => {
                        warn!(
                            "Failed to re-import route for party {} after dead_remote_routes: {}",
                            pubkey, e
                        );
                    }
                }
            }
        }
    }

    /// Check whether we already have a route for the given party.
    pub async fn has_route_for(&self, pubkey: &PublicKey) -> bool {
        self.received_routes.lock().await.contains_key(pubkey)
    }

    /// Register a route announcement from raw blob bytes (DHT fallback path).
    ///
    /// Same as `register_route_announcement` but takes raw bytes instead of
    /// a `RouteBlob`. Constructs a `RouteBlob` by importing to get the `RouteId`.
    pub async fn register_route_announcement_from_blob(
        &self,
        party_pubkey: PublicKey,
        blob_bytes: &[u8],
    ) -> MarketResult<bool> {
        let imported_route = import_peer_route(&self.api, blob_bytes.to_vec())
            .map_err(|e| MarketError::Network(format!("Failed to import DHT route blob: {e}")))?;

        let route_blob = RouteBlob {
            route_id: imported_route.clone(),
            blob: blob_bytes.to_vec(),
        };

        self.register_route_announcement(party_pubkey, route_blob)
            .await
    }

    /// Write this party's MPC route blob to its bid record subkey 1.
    ///
    /// This provides a DHT-backed fallback for route exchange: if `app_message`
    /// announcements fail (stale broadcast routes), peers can read the route
    /// blob from DHT instead.
    pub async fn write_route_to_dht(
        dht: &DHTOperations,
        bid_record_key: &RecordKey,
        bid_owner: &KeyPair,
        route_blob: &[u8],
    ) -> MarketResult<()> {
        let record = OwnedDHTRecord {
            key: bid_record_key.clone(),
            owner: bid_owner.clone(),
        };
        let entry = MpcRouteEntry {
            route_blob: route_blob.to_vec(),
            timestamp: now_unix(),
        };
        let data = entry.to_bytes()?;
        dht.set_value_at_subkey(&record, bid_subkeys::MPC_ROUTE, data)
            .await
    }

    /// Read a party's MPC route blob from their bid record subkey 1.
    ///
    /// Returns `None` if the party hasn't published a route blob yet.
    pub async fn read_route_from_dht(
        dht: &DHTOperations,
        bid_record_key: &RecordKey,
    ) -> MarketResult<Option<Vec<u8>>> {
        match dht
            .get_value_at_subkey(bid_record_key, bid_subkeys::MPC_ROUTE, true)
            .await?
        {
            Some(data) => {
                let entry = MpcRouteEntry::from_bytes(&data)?;
                Ok(Some(entry.route_blob))
            }
            None => Ok(None),
        }
    }

    /// Handle dead own routes reported by `VeilidUpdate::RouteChange`.
    ///
    /// Our own route id can appear in `dead_remote_routes` because own routes
    /// are self-imported under the same id: that entry only means the
    /// self-import left the remote cache, so we re-self-import and keep the
    /// route.  Only a death in `dead_routes` (the allocation itself) clears
    /// `my_route_id` so that `create_route` allocates a fresh one.  Returns
    /// the new `RouteBlob` if a route was recreated (caller should
    /// re-broadcast).
    pub async fn handle_dead_own_route(
        &mut self,
        dead: &[RouteId],
        dead_remote: &[RouteId],
    ) -> Option<RouteBlob> {
        let my_route = self.my_route_id.as_ref()?;
        if !dead.contains(my_route) {
            if dead_remote.contains(my_route) {
                // Only our *self-import* entry left the remote cache (LRU
                // eviction or a release of the same id); the allocation is
                // still alive.  Re-self-import instead of churning the route
                // and forcing every peer to process a RouteUpdate.
                if let Some(blob) = &self.my_route_blob {
                    match self_import_own_route(&self.api, &blob.blob) {
                        Ok(_) => debug!(
                            "Own MPC route {} reported in dead_remote_routes; re-self-imported",
                            my_route
                        ),
                        Err(e) => warn!("Failed to re-self-import own MPC route: {}", e),
                    }
                }
            }
            return None;
        }

        info!(
            "Own MPC route {} died - recreating for party {}",
            my_route, self.party_id
        );

        // Clear so create_route() will allocate a new one.  The replacement
        // is our own allocation even if the dead route was borrowed, so it
        // must be released by this manager.
        self.my_route_id = None;
        self.my_route_blob = None;
        self.borrowed_route = false;

        match self.create_route().await {
            Ok(new_id) => {
                info!("Recreated own MPC route: {}", new_id);
                self.my_route_blob.clone()
            }
            Err(e) => {
                warn!("Failed to recreate own MPC route: {}", e);
                None
            }
        }
    }
}

#[cfg(test)]
mod snapshot_tests {
    #[tokio::test]
    async fn own_route_in_dead_remote_routes_is_not_recreated() {
        use crate::mocks::make_test_route_id;
        let veilid = OfflineVeilid::start().await;
        let mut mgr = MpcRouteManager::new(
            veilid.api.clone(),
            RoutingContexts::new(veilid.api.clone()),
            0,
        );
        let own = make_test_route_id(9);
        mgr.use_existing_route(own.clone(), vec![1, 2, 3]);

        // Our id in dead_remote_routes only means the self-import entry left
        // the remote cache: keep the route, announce nothing.
        assert!(mgr
            .handle_dead_own_route(&[], std::slice::from_ref(&own))
            .await
            .is_none());
        assert_eq!(
            mgr.get_my_route_blob().map(|b| b.route_id.clone()),
            Some(own)
        );

        // Unrelated deaths are ignored entirely.
        let other = make_test_route_id(10);
        assert!(mgr
            .handle_dead_own_route(std::slice::from_ref(&other), std::slice::from_ref(&other))
            .await
            .is_none());
        assert!(mgr.get_my_route_blob().is_some());
        drop(mgr);
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn dead_borrowed_route_replacement_is_owned() {
        use crate::mocks::make_test_route_id;
        let veilid = OfflineVeilid::start().await;
        let mut mgr = MpcRouteManager::new(
            veilid.api.clone(),
            RoutingContexts::new(veilid.api.clone()),
            0,
        );
        let borrowed = make_test_route_id(11);
        mgr.use_existing_route(borrowed.clone(), vec![1, 2, 3]);
        assert!(mgr.borrowed_route);

        // The borrowed allocation died: whatever replaces it (an offline
        // node cannot allocate one) is ours to release, not the coordinator's.
        let _ = mgr
            .handle_dead_own_route(std::slice::from_ref(&borrowed), &[])
            .await;
        assert!(!mgr.borrowed_route);
        assert_ne!(
            mgr.get_my_route_blob().map(|b| b.route_id.clone()),
            Some(borrowed)
        );
        drop(mgr);
        veilid.shutdown().await;
    }

    use super::*;
    use crate::mocks::{make_test_public_key, OfflineVeilid};

    #[tokio::test]
    async fn snapshot_shares_ready_and_route_maps_without_the_lock() {
        let veilid = OfflineVeilid::start().await;
        let manager = Arc::new(Mutex::new(MpcRouteManager::new(
            veilid.api.clone(),
            RoutingContexts::new(veilid.api.clone()),
            0,
        )));

        // Network senders work on a snapshot taken under a short lock...
        let snapshot = manager.lock().await.snapshot();
        // ...so a peer's handler can still take the manager lock meanwhile.
        let guard = manager.try_lock().expect("lock free while snapshot sends");
        drop(guard);

        // Acks registered through the snapshot are visible to the manager.
        let peer = make_test_public_key(4);
        assert!(snapshot.register_ready(peer.clone(), 3, 1).await);
        let mgr = manager.lock().await;
        assert_eq!(mgr.ready_count().await, 1);
        assert_eq!(mgr.check_party_count_mismatch(3).await, None);
        assert!(Arc::ptr_eq(&mgr.received_routes, &snapshot.received_routes));
        drop(mgr);
        drop(snapshot);
        drop(manager);
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn signals_from_outside_the_party_set_are_not_counted() {
        let veilid = OfflineVeilid::start().await;
        let mut mgr = MpcRouteManager::new(
            veilid.api.clone(),
            RoutingContexts::new(veilid.api.clone()),
            0,
        );
        let (member, outsider) = (make_test_public_key(1), make_test_public_key(2));

        // Before the party set is known every authenticated party counts.
        assert!(mgr.is_party(&outsider));

        mgr.set_party_signers(HashMap::from([(member.clone(), [1; 32])]));
        assert!(mgr.is_party(&member));
        assert!(!mgr.is_party(&outsider));

        mgr.register_ready(member, 2, 1).await;
        mgr.register_ready(outsider, 3, 1).await;
        assert_eq!(mgr.ready_count().await, 1);
        assert_eq!(mgr.check_party_count_mismatch(2).await, None);
        assert_eq!(mgr.check_party_count_mismatch(1).await, Some(2));
        drop(mgr);
        veilid.shutdown().await;
    }
}

#[cfg(test)]
mod ready_ack_tests {
    use super::*;
    use crate::mocks::{make_test_public_key, make_test_record_key};

    const NOW: u64 = 1_000_000;

    fn ack(listing: &RecordKey, party: &PublicKey, n: u32, ts: u64, key: &SigningKey) -> Vec<u8> {
        AuctionMessage::mpc_ready(listing.clone(), party.clone(), n, ts)
            .to_signed_bytes(key)
            .unwrap()
    }

    #[test]
    fn signed_ack_from_target_yields_its_own_count() {
        let key = SigningKey::from_bytes(&[5u8; 32]);
        let signer = key.verifying_key().to_bytes();
        let (listing, peer) = (make_test_record_key(1), make_test_public_key(2));
        let bytes = ack(&listing, &peer, 4, NOW, &key);
        assert_eq!(
            parse_ready_ack(&bytes, &listing, &peer, Some(&signer), NOW),
            Some((4, NOW))
        );
    }

    #[test]
    fn unauthenticated_or_mismatched_acks_are_rejected() {
        let key = SigningKey::from_bytes(&[5u8; 32]);
        let other = SigningKey::from_bytes(&[6u8; 32]);
        let signer = key.verifying_key().to_bytes();
        let (listing, peer) = (make_test_record_key(1), make_test_public_key(2));

        // Pre-fix wire format: bare, unsigned AuctionMessage echo.
        let unsigned = AuctionMessage::mpc_ready(listing.clone(), peer.clone(), 4, NOW)
            .to_bytes()
            .unwrap();
        assert_eq!(
            parse_ready_ack(&unsigned, &listing, &peer, Some(&signer), NOW),
            None
        );
        // Plain ACK byte.
        assert_eq!(
            parse_ready_ack(&[0x01], &listing, &peer, Some(&signer), NOW),
            None
        );
        // Signed by someone else.
        let forged = ack(&listing, &peer, 4, NOW, &other);
        assert_eq!(
            parse_ready_ack(&forged, &listing, &peer, Some(&signer), NOW),
            None
        );
        // Claims to be a different party than the route we called.
        let wrong_party = ack(&listing, &make_test_public_key(9), 4, NOW, &key);
        assert_eq!(
            parse_ready_ack(&wrong_party, &listing, &peer, Some(&signer), NOW),
            None
        );
        // Different listing.
        let wrong_listing = ack(&make_test_record_key(2), &peer, 4, NOW, &key);
        assert_eq!(
            parse_ready_ack(&wrong_listing, &listing, &peer, Some(&signer), NOW),
            None
        );
        // Stale timestamp.
        let stale = ack(&listing, &peer, 4, NOW - 3600, &key);
        assert_eq!(
            parse_ready_ack(&stale, &listing, &peer, Some(&signer), NOW),
            None
        );
        // Unknown signer binding.
        let good = ack(&listing, &peer, 4, NOW, &key);
        assert_eq!(parse_ready_ack(&good, &listing, &peer, None, NOW), None);
    }
}
