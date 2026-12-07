//! MPC session lifecycle: route exchange, readiness barrier, execution, and post-MPC verification.
//!
//! [`MpcOrchestrator`] is extracted from `AuctionCoordinator` to separate MPC concerns
//! (tunnel proxy, route management, MP-SPDZ process spawning) from auction coordination
//! (bid announcements, listing management, DHT updates).

use ed25519_dalek::SigningKey;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};
use veilid_core::{PublicKey, RecordKey, RouteId, Target, VeilidAPI};

use super::bid_announcement::BidAnnouncementRegistry;
use super::bid_ops::BidOperations;
use super::bid_storage::BidStorage;
use super::dht::DHTOperations;
use super::mpc::MpcTunnelProxy;
use super::mpc_execution::{
    compile_mpc_program, parse_mpc_stderr_metrics, spawn_mpc_party, MpcCleanupGuard,
    MpcResultContract,
};
use super::mpc_route_watch::{PeerRouteChange, PeerRouteWatches};
use super::mpc_routes::MpcRouteManager;
pub(crate) use super::mpc_verification::VerificationState;
use super::routing::{Backoff, RoutingContexts};
use crate::config;
use crate::config::subkeys;
use crate::error::{MarketError, MarketResult};
use crate::marketplace::BidIndex;

pub(crate) type RouteManagerMap = Arc<Mutex<HashMap<RecordKey, Arc<Mutex<MpcRouteManager>>>>>;
pub(crate) type VerificationMap = Arc<Mutex<HashMap<RecordKey, VerificationState>>>;

/// Current phase of an auction's MPC lifecycle, exposed to the UI.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum AuctionPhase {
    /// Listing is active (bidding open).
    #[default]
    Active,
    /// Collecting MPC route announcements from all parties.
    CollectingRoutes,
    /// Waiting for all parties to signal readiness.
    ReadinessBarrier,
    /// MASCOT MPC computation is executing.
    MpcExecuting,
    /// Post-MPC winner verification in progress.
    Verifying,
    /// Auction completed (winner determined, decryption key delivered).
    Completed,
}

impl AuctionPhase {
    /// Human-readable label for the UI.
    pub const fn display_label(&self) -> &'static str {
        match self {
            Self::Active => "Waiting for auction end",
            Self::CollectingRoutes => "Collecting routes...",
            Self::ReadinessBarrier => "Readiness barrier...",
            Self::MpcExecuting => "MPC executing...",
            Self::Verifying => "MPC complete - verifying...",
            Self::Completed => "Completed",
        }
    }
}

impl fmt::Display for AuctionPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.display_label())
    }
}

/// Intermediate state from building party maps for MPC execution.
struct MpcPartyState {
    bid_value: u64,
    party_signers: HashMap<usize, [u8; 32]>,
    party_blobs: HashMap<usize, Vec<u8>>,
    live_routes: Option<Arc<Mutex<HashMap<PublicKey, RouteId>>>>,
    live_blobs: Option<Arc<Mutex<HashMap<PublicKey, Vec<u8>>>>>,
    party_pubkeys: HashMap<usize, PublicKey>,
}

/// Validate that the number of parties is sufficient for MPC.
/// Requires at least 2 parties (seller + 1 bidder).
pub const fn validate_auction_parties(num_parties: usize) -> Result<(), &'static str> {
    if num_parties < 2 {
        Err("MPC requires at least 2 parties")
    } else {
        Ok(())
    }
}

/// Generate hosts file content for MP-SPDZ.
/// All parties use localhost since Veilid handles actual routing.
pub(crate) fn generate_hosts_content(num_parties: usize) -> String {
    "127.0.0.1\n".repeat(num_parties)
}

/// Orchestrates MPC execution: route exchange, tunnel proxy lifecycle, bid verification.
///
/// Extracted from `AuctionCoordinator` to separate MPC concerns from auction
/// coordination (bid announcements, listing management, DHT updates).
pub struct MpcOrchestrator {
    pub(crate) api: VeilidAPI,
    /// Routing contexts built once per node and shared with route managers,
    /// tunnel proxies and the auction coordinator.
    pub(crate) routing: RoutingContexts,
    pub(crate) dht: DHTOperations,
    pub(crate) my_node_id: PublicKey,
    pub(crate) bid_storage: BidStorage,
    pub(crate) node_offset: u16,
    /// Ed25519 signing key for authenticating outgoing messages.
    pub(crate) signing_key: SigningKey,
    /// Active MPC tunnel proxies keyed by session ID (listing key string).
    /// Supports concurrent auctions; each auction gets its own tunnel.
    pub(crate) active_tunnel_proxies: Arc<Mutex<HashMap<String, MpcTunnelProxy>>>,
    /// MPC route managers per auction: Map<listing_key, MpcRouteManager>
    pub(crate) route_managers: RouteManagerMap,
    /// Pending verifications: listing_key -> (winner_pubkey, mpc_winning_bid, verified?)
    pub(crate) pending_verifications: VerificationMap,
    /// Listings where this node is the expected winner (set from bidder MPC output).
    pub(crate) expected_winner_listings: Arc<Mutex<HashSet<RecordKey>>>,
    /// Seller challenges (already signer-validated) that arrived before our
    /// own MPC result marked us as the expected winner.  Replayed by
    /// `mark_expected_winner`.  Guarded by `expected_winner_listings`
    /// (always locked after it) so check-or-buffer and mark-and-drain are
    /// atomic with respect to each other.
    early_challenges: Arc<Mutex<HashSet<RecordKey>>>,
    /// Listings currently in MPC route-exchange / execution flow.
    pub(crate) active_auctions: Arc<Mutex<HashSet<RecordKey>>>,
    /// MPC messages that arrived before the tunnel proxy was created,
    /// keyed by session ID (listing key string). Flushed per-session
    /// once the corresponding tunnel proxy is activated.
    #[allow(clippy::type_complexity)]
    pub(crate) pending_mpc_messages: Arc<Mutex<HashMap<String, Vec<(Vec<u8>, [u8; 32])>>>>,
    /// Set when MPC execution begins so the monitoring loop refreshes
    /// broadcast routes afterwards.  Routes go stale during MPC (keepalive
    /// suppressed), and refreshing prevents relay nodes from correlating
    /// traffic across sessions.  NOT set on route-exchange failure because MPC
    /// never ran, so the route is still clean and other parties may have
    /// it cached for retry convergence.
    needs_route_refresh: Arc<std::sync::atomic::AtomicBool>,
    /// Monotonic counter for assigning non-overlapping TCP port slots to
    /// concurrent MPC tunnel proxies.  Each session advances by `num_parties`
    /// so the ports don't collide.  Wraps within the 10-port window allocated
    /// per node by `base_port_for_offset`.
    port_slot_counter: std::sync::atomic::AtomicU16,
    /// Current MPC phase per listing, exposed to the UI for live progress.
    auction_phases: Arc<Mutex<HashMap<RecordKey, AuctionPhase>>>,
}

impl MpcOrchestrator {
    /// Create a new orchestrator bound to a Veilid node.
    ///
    /// The orchestrator shares the same `DHTOperations` and `BidStorage` as
    /// the parent `AuctionCoordinator`, and generates its own MPC route
    /// managers per auction.
    pub fn new(
        api: VeilidAPI,
        dht: DHTOperations,
        my_node_id: PublicKey,
        bid_storage: BidStorage,
        node_offset: u16,
        signing_key: SigningKey,
    ) -> Self {
        Self {
            routing: RoutingContexts::new(api.clone()),
            api,
            dht,
            my_node_id,
            bid_storage,
            node_offset,
            signing_key,
            active_tunnel_proxies: Arc::new(Mutex::new(HashMap::new())),
            route_managers: Arc::new(Mutex::new(HashMap::new())),
            pending_verifications: Arc::new(Mutex::new(HashMap::new())),
            expected_winner_listings: Arc::new(Mutex::new(HashSet::new())),
            early_challenges: Arc::new(Mutex::new(HashSet::new())),
            active_auctions: Arc::new(Mutex::new(HashSet::new())),
            pending_mpc_messages: Arc::new(Mutex::new(HashMap::new())),
            needs_route_refresh: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            port_slot_counter: std::sync::atomic::AtomicU16::new(0),
            auction_phases: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Access to route managers (needed by AuctionCoordinator for message handling)
    pub const fn route_managers(&self) -> &RouteManagerMap {
        &self.route_managers
    }

    /// Access to pending verifications (needed by AuctionCoordinator for message handling)
    pub(crate) const fn pending_verifications(&self) -> &VerificationMap {
        &self.pending_verifications
    }

    /// Access to active tunnel proxies (needed by AuctionCoordinator for message forwarding)
    pub const fn active_tunnel_proxies(&self) -> &Arc<Mutex<HashMap<String, MpcTunnelProxy>>> {
        &self.active_tunnel_proxies
    }

    /// Buffer an MPC message that arrived before the tunnel proxy was created.
    pub async fn buffer_mpc_message(&self, session_id: &str, payload: Vec<u8>, signer: [u8; 32]) {
        self.pending_mpc_messages
            .lock()
            .await
            .entry(session_id.to_string())
            .or_default()
            .push((payload, signer));
    }

    /// Flush buffered MPC messages for a specific session to its tunnel proxy.
    pub async fn flush_buffered_mpc_messages(&self, session_id: &str) {
        let buffered: Vec<_> = self
            .pending_mpc_messages
            .lock()
            .await
            .remove(session_id)
            .unwrap_or_default();
        if buffered.is_empty() {
            return;
        }
        let proxy = self
            .active_tunnel_proxies
            .lock()
            .await
            .get(session_id)
            .cloned();
        if let Some(proxy) = proxy {
            info!(
                "Flushing {} buffered MPC messages for session {}",
                buffered.len(),
                session_id
            );
            for (payload, signer) in buffered {
                if let Err(e) = proxy.process_message(payload, signer).await {
                    debug!("Error processing buffered MPC message: {}", e);
                }
            }
        }
    }

    /// Mark a listing where this node is the expected winner.
    ///
    /// Returns `true` if a seller challenge arrived earlier (before our MPC
    /// result) and was buffered; the caller must answer it now since the
    /// seller already got its ACK and will not re-send.
    pub async fn mark_expected_winner(&self, listing_key: &RecordKey) -> bool {
        let mut expected = self.expected_winner_listings.lock().await;
        expected.insert(listing_key.clone());
        let had_early = self.early_challenges.lock().await.remove(listing_key);
        drop(expected);
        had_early
    }

    /// Returns `true` if we are the expected winner for the listing;
    /// otherwise buffers the (already signer-validated) challenge so
    /// `mark_expected_winner` can replay it once our MPC result arrives.
    pub async fn accept_or_buffer_challenge(&self, listing_key: &RecordKey) -> bool {
        let expected = self.expected_winner_listings.lock().await;
        if expected.contains(listing_key) {
            return true;
        }
        let mut early = self.early_challenges.lock().await;
        if early.len() < config::MAX_EARLY_CHALLENGES {
            early.insert(listing_key.clone());
        } else {
            warn!("Early challenge buffer full; dropping challenge for {listing_key}");
        }
        drop(early);
        drop(expected);
        false
    }

    /// Clear expected-winner state for a listing.
    pub async fn clear_expected_winner(&self, listing_key: &RecordKey) {
        let mut expected = self.expected_winner_listings.lock().await;
        expected.remove(listing_key);
        self.early_challenges.lock().await.remove(listing_key);
        drop(expected);
    }

    /// Returns whether this node is the expected winner for the listing.
    pub async fn is_expected_winner(&self, listing_key: &RecordKey) -> bool {
        self.expected_winner_listings
            .lock()
            .await
            .contains(listing_key)
    }

    /// Returns true when at least one auction is actively running MPC flow.
    pub async fn has_active_auctions(&self) -> bool {
        !self.active_auctions.lock().await.is_empty()
    }

    /// Atomically check whether an auction is already active and, if not, mark
    /// it active.  Returns `true` if successfully marked (was not active),
    /// `false` if it was already active.  This eliminates the TOCTOU window
    /// between a separate `is_auction_active` check and `mark_auction_active`.
    pub async fn try_mark_auction_active(&self, listing_key: &RecordKey) -> bool {
        let mut set = self.active_auctions.lock().await;
        if set.contains(listing_key) {
            return false;
        }
        set.insert(listing_key.clone());
        true
    }

    /// Remove an auction from the active set.
    pub async fn mark_auction_inactive(&self, listing_key: &RecordKey) {
        self.active_auctions.lock().await.remove(listing_key);
    }

    /// Check and clear the "needs route refresh" flag.  Returns true once
    /// after each MPC completion, then resets to false.
    pub fn take_needs_route_refresh(&self) -> bool {
        self.needs_route_refresh
            .swap(false, std::sync::atomic::Ordering::Relaxed)
    }

    /// Get the current auction phase for a listing.
    pub async fn get_auction_phase(&self, listing_key: &RecordKey) -> AuctionPhase {
        self.auction_phases
            .lock()
            .await
            .get(listing_key)
            .cloned()
            .unwrap_or_default()
    }

    /// Get cumulative (bytes_sent, bytes_recv) for the MPC tunnel of a listing.
    pub async fn get_mpc_traffic(&self, listing_key: &RecordKey) -> (u64, u64) {
        let session_id = listing_key.to_string();
        let proxies = self.active_tunnel_proxies.lock().await;
        if let Some(proxy) = proxies.get(&session_id) {
            proxy.traffic_bytes()
        } else {
            (0, 0)
        }
    }

    /// Get a snapshot of the traffic ring buffer for a listing's tunnel proxy.
    pub async fn get_mpc_traffic_log(
        &self,
        listing_key: &RecordKey,
    ) -> Vec<super::mpc::TrafficEntry> {
        let session_id = listing_key.to_string();
        let proxies = self.active_tunnel_proxies.lock().await;
        if let Some(proxy) = proxies.get(&session_id) {
            proxy.traffic_log_snapshot().await
        } else {
            Vec::new()
        }
    }

    /// Set the auction phase for a listing (public for coordinator use).
    pub async fn set_auction_phase(&self, listing_key: &RecordKey, phase: AuctionPhase) {
        info!(listing_key = %listing_key, phase = %phase, "Auction phase transition");
        self.auction_phases
            .lock()
            .await
            .insert(listing_key.clone(), phase);
    }

    /// Pre-create a route manager for an auction so we can receive route announcements
    /// even before the auction ends.
    pub async fn ensure_route_manager(&self, listing_key: &RecordKey) {
        let key = listing_key.clone();
        let mut managers = self.route_managers.lock().await;

        if !managers.contains_key(&key) {
            let route_manager = Arc::new(Mutex::new(MpcRouteManager::new(
                self.api.clone(),
                self.routing.clone(),
                0, // Party ID unknown until auction ends; used only in log messages
            )));
            managers.insert(key.clone(), route_manager);
            drop(managers);
            info!(
                "Created route manager for listing {} to receive route announcements",
                listing_key
            );
        }
    }

    /// Handle auction end: the full MPC lifecycle from route exchange to verification.
    ///
    /// Steps: validate party count, assign party IDs from `bid_index`, exchange MPC
    /// routes, run readiness barrier, compile MP-SPDZ program, spawn tunnel proxy,
    /// execute `mascot-party.x`, parse output, and (for seller) initiate winner
    /// verification. (`needs_route_refresh` is signalled later, from
    /// `cleanup_route_manager`, once this role is done with the session routes.)
    #[tracing::instrument(skip_all, fields(listing_key = %listing_key, listing_title, session_id))]
    #[allow(clippy::too_many_lines)]
    pub async fn handle_auction_end(
        &self,
        listing_key: &RecordKey,
        bid_index: BidIndex,
        listing_title: &str,
        peer_route_blobs: &[(String, Vec<u8>)],
        seller_pubkey: &PublicKey,
        broadcast_route: Option<&(RouteId, Vec<u8>)>,
    ) -> MarketResult<()> {
        // Record a short session ID in the span for correlating all log lines in this MPC run.
        let session_id = hex::encode(rand::random::<[u8; 4]>());
        tracing::Span::current().record("session_id", session_id.as_str());

        info!(listing_title, "Handling auction end");

        if bid_index.bids.is_empty() {
            // We only reach here when we know we bid on this listing
            // (checked by handle_auction_end_wrapper), so an empty index
            // means the DHT hasn't propagated yet; retry.
            warn!(
                "No bids discovered for listing '{}' - DHT may not have propagated",
                listing_title
            );
            return Err(MarketError::NotFound(
                "No bids discovered yet, DHT may not have propagated".into(),
            ));
        }

        info!(
            bid_count = bid_index.bids.len(),
            "Discovered bids for auction"
        );

        // Sort bidders: seller = party 0, remaining sorted by pubkey
        let sorted_bidders = bid_index.sorted_bidders(seller_pubkey);

        // MPC requires at least 2 parties.
        // Return Err so the monitoring loop retries since DHT propagation may
        // not have completed yet, and more bids may appear on the next tick.
        if validate_auction_parties(sorted_bidders.len()).is_err() {
            warn!(
                "Auction for '{}' has only {} parties, but MPC requires at least 2 - will retry.",
                listing_title,
                sorted_bidders.len()
            );
            return Err(MarketError::NotFound(format!(
                "Only {} parties discovered (need ≥ 2), DHT may not have propagated yet",
                sorted_bidders.len()
            )));
        }

        // Check if we're a bidder
        let my_party_id = sorted_bidders.iter().position(|b| b == &self.my_node_id);

        match my_party_id {
            Some(party_id) => {
                let active_key = listing_key.clone();
                self.active_auctions.lock().await.insert(active_key.clone());
                self.set_auction_phase(listing_key, AuctionPhase::CollectingRoutes)
                    .await;

                info!(
                    "I am Party {} in this {}-party auction",
                    party_id,
                    sorted_bidders.len()
                );

                // Build bidder → bid_record_key mapping for DHT-backed route exchange.
                let bid_record_keys: HashMap<PublicKey, RecordKey> = bid_index
                    .bids
                    .iter()
                    .map(|b| (b.bidder.clone(), b.bid_key.clone()))
                    .collect();

                // Bidder → signing key, to authenticate MpcReady acks.
                let party_signers: HashMap<PublicKey, [u8; 32]> = bid_index
                    .bids
                    .iter()
                    .map(|b| (b.bidder.clone(), b.signing_pubkey))
                    .collect();

                let auction_start = std::time::Instant::now();
                let result = async {
                    // Exchange routes + readiness barrier with other parties
                    let route_start = std::time::Instant::now();
                    let routes = self
                        .exchange_mpc_routes(
                            listing_key,
                            party_id,
                            &sorted_bidders,
                            peer_route_blobs,
                            broadcast_route,
                            &bid_record_keys,
                            party_signers,
                        )
                        .await?;
                    let route_secs = route_start.elapsed().as_secs_f64();
                    info!("BENCH: {{\"event\":\"phase\",\"name\":\"route_exchange\",\"secs\":{route_secs:.2}}}");

                    // Trigger MPC execution
                    self.execute_mpc_auction(
                        party_id,
                        sorted_bidders.len(),
                        &bid_index,
                        routes,
                        &sorted_bidders,
                        seller_pubkey,
                    )
                    .await
                }
                .await;
                let total_secs = auction_start.elapsed().as_secs_f64();
                info!(
                    "BENCH: {{\"event\":\"auction_complete\",\"total_secs\":{total_secs:.2},\"num_parties\":{}}}",
                    sorted_bidders.len()
                );

                self.active_auctions.lock().await.remove(&active_key);
                if result.is_ok() {
                    // Only transition to Verifying if not already Completed
                    // (losers set Completed inside handle_bidder_mpc_result).
                    let current = self.get_auction_phase(listing_key).await;
                    if current != AuctionPhase::Completed {
                        self.set_auction_phase(listing_key, AuctionPhase::Verifying)
                            .await;
                    }
                }
                // On failure (barrier timeout, route collection timeout),
                // reset stale route state so the next retry starts fresh.
                // Ready signals are preserved (see Phase 2 race comment).
                // Do NOT refresh the broadcast route on failure since it's still
                // valid and other parties may have cached it.  Refreshing it
                // invalidates their cached copy, preventing route convergence
                // in concurrent auction scenarios.
                if result.is_err() {
                    let managers = self.route_managers.lock().await;
                    if let Some(manager) = managers.get(listing_key) {
                        manager.lock().await.reset_routes().await;
                    }
                }

                result?;
            }
            None => {
                debug!("Not a bidder in this auction, skipping MPC participation");
            }
        }

        Ok(())
    }

    /// Exchange MPC routes with all other bidders, then wait for all parties
    /// to signal readiness before returning.
    #[tracing::instrument(skip_all, fields(listing_key = %listing_key))]
    pub async fn exchange_mpc_routes(
        &self,
        listing_key: &RecordKey,
        my_party_id: usize,
        bidders: &[PublicKey],
        peer_route_blobs: &[(String, Vec<u8>)],
        broadcast_route: Option<&(RouteId, Vec<u8>)>,
        bid_record_keys: &HashMap<PublicKey, RecordKey>,
        party_signers: HashMap<PublicKey, [u8; 32]>,
    ) -> MarketResult<HashMap<usize, RouteId>> {
        info!(num_parties = bidders.len(), "Exchanging MPC routes");

        // Get existing route manager or create a new one
        let key = listing_key.clone();
        let route_manager = {
            let mut managers = self.route_managers.lock().await;
            managers.entry(key.clone()).or_insert_with(|| {
                info!("Creating new route manager for listing {} (should have been created earlier)", listing_key);
                Arc::new(Mutex::new(MpcRouteManager::new(
                    self.api.clone(),
                    self.routing.clone(),
                    my_party_id,
                )))
            }).clone()
        };

        // Reuse the broadcast route (maintained by keepalive) if available,
        // otherwise create a fresh MPC-specific route.  Broadcast routes
        // survive much longer because the coordinator refreshes them.
        // The route is marked as "borrowed" so reset_routes/refresh_own_route
        // won't release it (the coordinator owns its lifecycle).
        let my_route_id = {
            let mut mgr = route_manager.lock().await;
            mgr.set_party_signers(party_signers);
            if let Some((route_id, blob)) = broadcast_route {
                mgr.use_existing_route(route_id.clone(), blob.clone());
                route_id.clone()
            } else {
                mgr.create_route().await?
            }
        };

        info!(
            "Created Veilid route for Party {}: {}",
            my_party_id, my_route_id
        );

        // Broadcast our route via peer private routes
        {
            let my_pubkey = &bidders[my_party_id];
            let mgr = route_manager.lock().await.snapshot();
            mgr.broadcast_route_announcement(
                listing_key,
                my_pubkey,
                peer_route_blobs,
                &self.signing_key,
            )
            .await?;
        }

        // Register our own route (so we include ourselves in the assembly)
        {
            let mgr = route_manager.lock().await;
            let my_pubkey = bidders[my_party_id].clone();
            let my_route_blob = mgr
                .get_my_route_blob()
                .ok_or_else(|| MarketError::InvalidState("Route blob not found".into()))?
                .clone();
            drop(mgr);
            route_manager
                .lock()
                .await
                .register_route_announcement(my_pubkey, my_route_blob)
                .await?;
        }

        // DHT-backed route exchange: write own route blob to bid record subkey 1.
        self.write_own_route_to_dht(&route_manager, listing_key, bid_record_keys)
            .await;

        // Phase 1: Route collection
        self.collect_party_routes(
            &route_manager,
            listing_key,
            my_party_id,
            bidders,
            peer_route_blobs,
            bid_record_keys,
        )
        .await?;

        // Phase 2: Readiness barrier
        self.set_auction_phase(listing_key, AuctionPhase::ReadinessBarrier)
            .await;
        self.run_readiness_barrier(
            &route_manager,
            listing_key,
            my_party_id,
            bidders,
            peer_route_blobs,
            bid_record_keys,
        )
        .await?;

        // Phase 3: Reassemble the routes collected in Phase 1.
        //
        // 5e trial: the post-barrier full refresh (fresh route + broadcast +
        // DHT rewrite + propagation wait + DHT poll) dated from when the
        // barrier took 30-120s and Phase 1 routes died during it. The barrier
        // now completes in seconds, so re-import + assemble is sufficient.
        let routes = {
            let mgr = route_manager.lock().await;
            mgr.refresh_routes().await;
            mgr.assemble_party_routes(bidders).await?
        };
        info!("Assembled {} party routes post-barrier", routes.len());
        Ok(routes)
    }

    /// Write own MPC route blob to bid record subkey 1 (DHT fallback for route exchange).
    async fn write_own_route_to_dht(
        &self,
        route_manager: &Arc<Mutex<MpcRouteManager>>,
        listing_key: &RecordKey,
        bid_record_keys: &HashMap<PublicKey, RecordKey>,
    ) {
        let Some(bid_key) = bid_record_keys.get(&self.my_node_id) else {
            return;
        };
        let Some(bid_owner) = self.bid_storage.get_bid_owner(listing_key).await else {
            return;
        };
        let blob = route_manager
            .lock()
            .await
            .get_my_route_blob()
            .map(|rb| rb.blob.clone());
        let Some(blob_bytes) = blob else {
            return;
        };
        match MpcRouteManager::write_route_to_dht(&self.dht, bid_key, &bid_owner, &blob_bytes).await
        {
            Ok(()) => debug!("Wrote MPC route blob to DHT bid record {}", bid_key),
            Err(e) => warn!("Failed to write MPC route to DHT (non-fatal): {}", e),
        }
    }

    /// Execute the MPC auction computation
    #[allow(clippy::too_many_lines)]
    async fn execute_mpc_auction(
        &self,
        party_id: usize,
        num_parties: usize,
        bid_index: &BidIndex,
        routes: HashMap<usize, RouteId>,
        all_parties: &[PublicKey],
        seller_pubkey: &PublicKey,
    ) -> MarketResult<()> {
        info!(
            "Executing {}-party MPC auction as Party {}",
            num_parties, party_id
        );
        self.set_auction_phase(&bid_index.listing_key, AuctionPhase::MpcExecuting)
            .await;

        // NOTE: the unlinkability route refresh is signalled from
        // cleanup_route_manager(), NOT here. Setting it before MPC meant the
        // monitor refreshed the broadcast route as soon as the MPC process
        // exited — while the challenge/reveal/key-delivery handshake was
        // still using the session routes — killing them mid-verification and
        // costing two ~10 s app_call timeouts on every auction.

        let listing_key = &bid_index.listing_key;
        let maps = self
            .build_party_maps(bid_index, seller_pubkey, all_parties)
            .await?;

        // Session ID = listing key string (deterministic, all parties agree).
        let session_id = listing_key.to_string();

        // Each concurrent auction gets a distinct port slot within the 24-port
        // window allocated per node, so their TCP tunnel proxies don't collide.
        // Each slot claims `num_parties` ports; we cycle through non-overlapping
        // slot offsets within the 24-port window.
        #[allow(clippy::cast_possible_truncation)]
        let num_parties_u16 = num_parties as u16;
        let num_slots = (24u16 / num_parties_u16.max(1)).max(1);
        let slot_index = self
            .port_slot_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[allow(clippy::cast_possible_truncation)]
        let port_slot = (u64::from(slot_index) % u64::from(num_slots)) as u16 * num_parties_u16;

        // Start MPC tunnel proxy with the routes
        let tunnel_proxy = MpcTunnelProxy::new(super::mpc::MpcTunnelConfig {
            api: self.api.clone(),
            routing: self.routing.clone(),
            party_id,
            session_id: session_id.clone(),
            party_routes: routes,
            party_blobs: maps.party_blobs,
            node_offset: self.node_offset,
            port_slot,
            signing_key: self.signing_key.clone(),
            party_signers: maps.party_signers,
            live_routes: maps.live_routes,
            live_blobs: maps.live_blobs,
            party_pubkeys: maps.party_pubkeys,
        });
        tunnel_proxy.run()?;

        // Store tunnel proxy keyed by session so concurrent auctions route correctly
        self.active_tunnel_proxies
            .lock()
            .await
            .insert(session_id.clone(), tunnel_proxy.clone());

        // Flush any MPC messages for this session that arrived before the tunnel
        // proxy was created (from faster parties that already started their MPC execution).
        self.flush_buffered_mpc_messages(&session_id).await;

        // Warm up MPC routes: send Pings to all peers and wait until all
        // peers have pinged us back.  This ensures routes are alive and
        // delivering messages before starting MP-SPDZ (which has no tolerance
        // for message loss during the initial handshake).
        let synack_start = std::time::Instant::now();
        tunnel_proxy
            .syn_ack(
                std::time::Duration::from_secs(config::MPC_SYN_ACK_ROUND_SECS),
                config::MPC_SYN_ACK_MAX_ROUNDS,
            )
            .await?;

        // Phase 2 barrier: confirm ALL parties passed SYN/ACK before any
        // party launches MP-SPDZ.  Prevents partial starts when routes die
        // between SYN/ACK and MPC launch.
        tunnel_proxy
            .confirm_all_ready(std::time::Duration::from_secs(
                config::MPC_SYN_ACK_ROUND_SECS * u64::from(config::MPC_SYN_ACK_MAX_ROUNDS),
            ))
            .await?;
        let synack_secs = synack_start.elapsed().as_secs_f64();
        info!("BENCH: {{\"event\":\"phase\",\"name\":\"synack\",\"secs\":{synack_secs:.2}}}");

        let mp_spdz_dir = std::env::var(config::MP_SPDZ_DIR_ENV)
            .unwrap_or_else(|_| config::DEFAULT_MP_SPDZ_DIR.to_string());

        // Generate hosts file in temp dir (MP-SPDZ needs a real file for -ip).
        // The name is per node, not just per listing: co-located parties
        // (devnet, E2E) share temp_dir(), and each party's cleanup guard
        // removes its file, which would otherwise yank it from under a
        // party whose MP-SPDZ is still opening it ("Error opening HOSTS").
        let listing_key_str = listing_key.to_string();
        let listing_prefix = listing_key_str.get(5..15).unwrap_or("unknown");
        let hosts_file_name = format!("HOSTS-{listing_prefix}-{}", self.node_offset);
        let hosts_file_path = std::env::temp_dir().join(&hosts_file_name);

        // Write hosts file with all parties as localhost (Veilid handles actual routing)
        let hosts_content = generate_hosts_content(num_parties);
        tokio::fs::write(&hosts_file_path, &hosts_content)
            .await
            .map_err(|e| {
                MarketError::Process(format!(
                    "Failed to write hosts file {}: {e}",
                    hosts_file_path.display()
                ))
            })?;

        info!(
            "Wrote hosts file to {:?} for {} parties",
            hosts_file_path, num_parties
        );

        // RAII guard ensures tunnel proxy cleanup + hosts file removal on all exit paths
        let tunnel_stats = tunnel_proxy.clone();
        let _cleanup_guard = MpcCleanupGuard::new(tunnel_proxy, hosts_file_path.clone());

        // Compile MPC program for the specific number of parties
        let compile_start = std::time::Instant::now();
        compile_mpc_program(&mp_spdz_dir, num_parties).await?;
        let compile_secs = compile_start.elapsed().as_secs_f64();
        info!("BENCH: {{\"event\":\"phase\",\"name\":\"compile\",\"secs\":{compile_secs:.2}}}");

        // Spawn MP-SPDZ process and feed bid value via stdin.
        // Must match the tunnel proxy's port slot so MASCOT connects to the
        // correct local TCP listeners.
        let base_port = super::mpc::base_port_for_offset(self.node_offset) + port_slot;
        let mpc_start = std::time::Instant::now();
        let result = spawn_mpc_party(
            &mp_spdz_dir,
            party_id,
            num_parties,
            &hosts_file_path,
            maps.bid_value,
            base_port,
            1800, // 30-minute timeout for MASCOT OT over Veilid routes
        )
        .await;
        let mpc_wall_secs = mpc_start.elapsed().as_secs_f64();

        // On spawn/execution error, also cleanup route manager before propagating
        let process_output = match result {
            Ok(output) => output,
            Err(e) => {
                // Distinct event so the benchmark harness attributes this to
                // failure_reason=mpc (no mpc_complete line is emitted).
                info!(
                    "BENCH: {{\"event\":\"mpc_failed\",\"party_id\":{party_id},\"mpc_wall_secs\":{mpc_wall_secs:.2}}}"
                );
                self.active_tunnel_proxies.lock().await.remove(&session_id);
                self.cleanup_route_manager(listing_key).await;
                return Err(e);
            }
        };

        // Parse MP-SPDZ performance metrics from stderr and emit bench log.
        let stderr_str = String::from_utf8_lossy(&process_output.stderr);
        let perf = parse_mpc_stderr_metrics(&stderr_str);
        let (bytes_sent, bytes_recv) = tunnel_stats.traffic_bytes();
        let (app_calls_sent, app_calls_recv) = tunnel_stats.app_call_counts();
        info!(
            "BENCH: {}",
            super::mpc_execution::mpc_complete_bench_json(
                party_id,
                mpc_wall_secs,
                &perf,
                (bytes_sent, bytes_recv),
                (app_calls_sent, app_calls_recv),
            )
        );

        self.process_mpc_result(
            party_id,
            &process_output,
            listing_key,
            all_parties,
            bid_index,
        )
        .await?;

        // Remove this session's tunnel proxy before guard drops
        self.active_tunnel_proxies.lock().await.remove(&session_id);
        // _cleanup_guard drops here, calling tunnel_proxy.cleanup() + removing hosts file

        // Route manager cleanup is handled by the per-role handlers:
        //   - Losers: handle_bidder_mpc_result() cleans up immediately
        //   - No-sale sellers: handle_seller_mpc_result() cleans up immediately
        //   - Winners: cleaned up after receiving decryption hash (auction_coordinator)
        //   - Sellers with a sale: cleaned up after sending decryption hash (mpc_verification)
        Ok(())
    }

    /// Poll DHT for updated route blobs from peers whose routes we're missing
    /// or that may have refreshed their routes.
    ///
    /// Returns the number of new or updated routes found.
    async fn poll_dht_for_peer_routes(
        &self,
        route_manager: &Arc<Mutex<MpcRouteManager>>,
        bidders: &[PublicKey],
        bid_record_keys: &HashMap<PublicKey, RecordKey>,
        only_missing: bool,
    ) -> usize {
        // 1. Collect the list of bidders to query (lock briefly, then release).
        let to_query: Vec<(PublicKey, RecordKey)> = {
            let mgr = route_manager.lock().await;
            let mut list = Vec::new();
            for bidder in bidders {
                if only_missing && mgr.has_route_for(bidder).await {
                    continue;
                }
                if let Some(bid_key) = bid_record_keys.get(bidder) {
                    list.push((bidder.clone(), bid_key.clone()));
                }
            }
            drop(mgr);
            list
        };

        // 2. Do DHT reads concurrently (and without holding the route manager
        // lock).  Route discovery is the dominant benchmark phase, so
        // parallelizing the N-1 reads instead of awaiting them sequentially
        // is a headline latency win.
        let read_results =
            futures::future::join_all(to_query.iter().map(|(bidder, bid_key)| async move {
                let result = MpcRouteManager::read_route_from_dht(&self.dht, bid_key).await;
                (bidder.clone(), result)
            }))
            .await;

        let mut discovered: Vec<(PublicKey, Vec<u8>)> = Vec::new();
        for (bidder, result) in read_results {
            match result {
                Ok(Some(blob)) => discovered.push((bidder, blob)),
                Ok(None) => {} // Not yet published
                Err(e) => debug!("DHT route read failed for {}: {}", bidder, e),
            }
        }

        // 3. Re-acquire lock and batch-insert discovered routes.
        let mut found = 0;
        if !discovered.is_empty() {
            let mgr = route_manager.lock().await;
            for (bidder, blob) in discovered {
                match mgr
                    .register_route_announcement_from_blob(bidder.clone(), &blob)
                    .await
                {
                    Ok(true) => {
                        debug!("Got route for {} via DHT fallback", bidder);
                        found += 1;
                    }
                    Ok(false) => {} // Same route, no change
                    Err(e) => {
                        debug!("DHT route import failed for {}: {}", bidder, e);
                    }
                }
            }
        }
        found
    }

    /// Import the route announced by a watched peer, re-reading the DHT when
    /// the notification did not carry the value.
    async fn import_watched_route(
        &self,
        route_manager: &Arc<Mutex<MpcRouteManager>>,
        change: &PeerRouteChange,
        bid_record_keys: &HashMap<PublicKey, RecordKey>,
    ) {
        let blob = match change.decode_blob() {
            Ok(Some(blob)) => Some(blob),
            Ok(None) => match bid_record_keys.get(&change.bidder) {
                Some(bid_key) => MpcRouteManager::read_route_from_dht(&self.dht, bid_key)
                    .await
                    .unwrap_or_else(|e| {
                        debug!("DHT route re-read failed for {}: {}", change.bidder, e);
                        None
                    }),
                None => None,
            },
            Err(e) => {
                debug!("Bad watched route value for {}: {}", change.bidder, e);
                None
            }
        };
        let Some(blob) = blob else { return };
        let result = route_manager
            .lock()
            .await
            .register_route_announcement_from_blob(change.bidder.clone(), &blob)
            .await;
        match result {
            Ok(true) => debug!("Got route for {} via DHT watch", change.bidder),
            Ok(false) => {}
            Err(e) => debug!("Watched route import failed for {}: {}", change.bidder, e),
        }
    }

    /// Phase 1: Wait for all parties' route announcements.
    ///
    /// Routes arrive by `app_message` broadcast or, for peers that publish
    /// to their bid record, by DHT watch on its route subkey; a slow poll of
    /// those records backs up lost notifications.  The watches live until
    /// this returns.
    async fn collect_party_routes(
        &self,
        route_manager: &Arc<Mutex<MpcRouteManager>>,
        listing_key: &RecordKey,
        my_party_id: usize,
        bidders: &[PublicKey],
        peer_route_blobs: &[(String, Vec<u8>)],
        bid_record_keys: &HashMap<PublicKey, RecordKey>,
    ) -> MarketResult<()> {
        // Subscribe before the delay so no publish in between is missed.
        let watch_targets: Vec<(PublicKey, RecordKey)> = bidders
            .iter()
            .enumerate()
            .filter(|(party_id, _)| *party_id != my_party_id)
            .filter_map(|(_, bidder)| Some((bidder.clone(), bid_record_keys.get(bidder)?.clone())))
            .collect();
        let mut route_watches = PeerRouteWatches::new(&self.dht, &watch_targets).await;

        // The seller (party 0) may take extra time to fetch bid records
        // from DHT before creating its MPC route, so allow initial delay.
        tokio::time::sleep(std::time::Duration::from_secs(
            config::MPC_ROUTE_ANNOUNCE_DELAY_SECS,
        ))
        .await;

        let start = std::time::Instant::now();
        let max_wait = std::time::Duration::from_secs(config::MPC_ROUTE_COLLECTION_TIMEOUT_SECS);
        let mut rebroadcast_counter: u8 = 0;

        // Wake immediately when a new route announcement is registered
        // (see `MpcRouteManager::event_notify` docs), instead of always
        // waiting out the full poll tick.  The tick is still the sole driver
        // of the rebroadcast/DHT-fallback cadence below, so a missed
        // notification only costs one extra second - identical to the old
        // fixed-sleep behaviour.
        let notify = route_manager.lock().await.event_notify();
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(
            config::MPC_BARRIER_POLL_SECS,
        ));
        tick.tick().await; // consume the immediate first tick
                           // Its first tick fires at once: watches only report publishes made
                           // after they were installed, so one read covers routes peers had
                           // already written to their bid records.
        let mut safety_poll = tokio::time::interval(std::time::Duration::from_secs(
            config::MPC_ROUTE_SAFETY_POLL_SECS,
        ));

        loop {
            let received = {
                let mgr = route_manager.lock().await;
                mgr.assemble_party_routes(bidders).await?.len()
            };

            let expected = bidders.len();

            debug!("Route collection: have {}/{} routes", received, expected);

            if received >= expected {
                break;
            }
            if start.elapsed() >= max_wait {
                return Err(MarketError::Network(format!(
                    "Incomplete route exchange: got {received}/{expected} routes after {max_wait:?}"
                )));
            }

            tokio::select! {
                () = notify.notified() => continue,
                change = route_watches.next() => {
                    self.import_watched_route(route_manager, &change, bid_record_keys).await;
                    continue;
                }
                _ = safety_poll.tick() => {
                    // Backstop for lost watch notifications.
                    self.poll_dht_for_peer_routes(route_manager, bidders, bid_record_keys, true)
                        .await;
                    continue;
                }
                _ = tick.tick() => {}
            }

            // Periodically re-broadcast our route using the peer routes we
            // already have, so late-joining parties can receive our MPC
            // announcement.  Uses pre-fetched peer_route_blobs (no DHT
            // overhead).
            rebroadcast_counter = rebroadcast_counter.wrapping_add(1);
            if rebroadcast_counter.is_multiple_of(3) && !peer_route_blobs.is_empty() {
                let my_pubkey = &bidders[my_party_id];
                let mgr = route_manager.lock().await.snapshot();
                mgr.broadcast_route_announcement(
                    listing_key,
                    my_pubkey,
                    peer_route_blobs,
                    &self.signing_key,
                )
                .await?;
            }
        }

        Ok(())
    }

    /// Barrier rebroadcast tick: send `MpcReady` via MPC routes + broadcast routes.
    ///
    /// MPC-route sends use `app_call` whose response carries the responder's
    /// own `MpcReady` data back; a single round-trip registers **both** parties
    /// as ready.  Broadcast routes are a fallback for peers still in Phase 1
    /// (they haven't imported our MPC route yet).
    ///
    /// When sends fail (route genuinely dead), immediately create a fresh route,
    /// publish to DHT, and poll peers' DHT entries for their refreshed routes.
    #[allow(clippy::too_many_arguments)]
    async fn barrier_rebroadcast(
        &self,
        route_manager: &Arc<Mutex<MpcRouteManager>>,
        listing_key: &RecordKey,
        my_party_id: usize,
        bidders: &[PublicKey],
        num_parties: u32,
        peer_route_blobs: &[(String, Vec<u8>)],
        bid_record_keys: &HashMap<PublicKey, RecordKey>,
    ) {
        let my_pubkey = &bidders[my_party_id];
        let expected_peers = bidders.len() - 1;

        // Primary: send via MPC routes (ack carries peer's readiness back).
        // Network sends use a snapshot so the route-manager lock is never
        // held across app_call round-trips (see MpcRouteManager::snapshot).
        let mgr = route_manager.lock().await.snapshot();
        let mpc_sent = mgr
            .send_ready_via_mpc_routes(listing_key, my_pubkey, num_parties, &self.signing_key)
            .await
            .unwrap_or(0);

        // Fallback: broadcast routes for peers that haven't imported our MPC route
        if !peer_route_blobs.is_empty() {
            let _ = mgr
                .broadcast_mpc_ready(
                    listing_key,
                    my_pubkey,
                    num_parties,
                    peer_route_blobs,
                    &self.signing_key,
                )
                .await;
        }

        // If any sends failed, our route or peers' routes are dead.
        // Create a fresh route + publish to DHT so peers can find it,
        // and poll DHT for peers' refreshed routes.
        if mpc_sent < expected_peers {
            warn!("MpcReady delivery failed ({mpc_sent}/{expected_peers}), refreshing route");
            let my_pk = bidders[my_party_id].clone();
            let refreshed = route_manager
                .lock()
                .await
                .refresh_own_route(&my_pk)
                .await
                .is_ok();
            if refreshed {
                self.write_own_route_to_dht(route_manager, listing_key, bid_record_keys)
                    .await;
                if !peer_route_blobs.is_empty() {
                    let mgr = route_manager.lock().await.snapshot();
                    let _ = mgr
                        .broadcast_route_announcement(
                            listing_key,
                            &my_pk,
                            peer_route_blobs,
                            &self.signing_key,
                        )
                        .await;
                }
            }
            self.poll_dht_for_peer_routes(route_manager, bidders, bid_record_keys, false)
                .await;
        }
    }

    /// Phase 2: Readiness barrier: wait for all parties to signal `MpcReady`.
    ///
    /// Ready signals are accumulated (not cleared) to avoid a race where a
    /// party re-entering the barrier clears another party's signal.
    async fn run_readiness_barrier(
        &self,
        route_manager: &Arc<Mutex<MpcRouteManager>>,
        listing_key: &RecordKey,
        my_party_id: usize,
        bidders: &[PublicKey],
        peer_route_blobs: &[(String, Vec<u8>)],
        bid_record_keys: &HashMap<PublicKey, RecordKey>,
    ) -> MarketResult<()> {
        #[allow(clippy::cast_possible_truncation)] // party count always fits in u32
        let num_parties = bidders.len() as u32;
        {
            let mgr = route_manager.lock().await;
            mgr.register_ready(
                bidders[my_party_id].clone(),
                num_parties,
                crate::config::now_unix(),
            )
            .await;
            drop(mgr);
        }

        let my_pubkey = &bidders[my_party_id];
        {
            let mgr = route_manager.lock().await.snapshot();
            // Send via broadcast routes (reaches peers still in Phase 1)
            mgr.broadcast_mpc_ready(
                listing_key,
                my_pubkey,
                num_parties,
                peer_route_blobs,
                &self.signing_key,
            )
            .await?;
            // Also send via MPC routes (known-good from Phase 1)
            let _ = mgr
                .send_ready_via_mpc_routes(listing_key, my_pubkey, num_parties, &self.signing_key)
                .await;
            drop(mgr);
        }

        let barrier_start = std::time::Instant::now();
        // Allow 120s for the barrier: when a peer's barrier times out, it
        // retries the full handle_auction_end flow (DHT fetch + route
        // exchange) which takes ~30s.  120s accommodates multiple retry cycles.
        let barrier_timeout =
            std::time::Duration::from_secs(config::MPC_READINESS_BARRIER_TIMEOUT_SECS);
        let mut barrier_tick: u8 = 0;

        // Wake immediately when a new ready signal is registered (see
        // `MpcRouteManager::event_notify` docs); the periodic tick remains
        // the sole driver of the rebroadcast cadence below, so a missed
        // notification only costs one extra second - identical to the old
        // fixed-sleep behaviour.
        let notify = route_manager.lock().await.event_notify();
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(
            config::MPC_BARRIER_POLL_SECS,
        ));
        tick.tick().await; // consume the immediate first tick

        loop {
            let mgr = route_manager.lock().await;
            let ready = mgr.ready_count().await;
            let expected = bidders.len();

            // Detect bid-set divergence: if any peer reports a different party
            // count, our G-Set hasn't converged yet.  Fail fast so the retry
            // re-fetches bid_index from DHT (G-Set merge brings in missing bids).
            if let Some(their_count) = mgr.check_party_count_mismatch(num_parties).await {
                // Clear stale ready signals so they don't poison the next retry.
                mgr.clear_ready().await;
                drop(mgr);
                return Err(MarketError::Network(format!(
                    "Party count mismatch: we expect {num_parties} but a peer reports {their_count} - \
                     bid set not yet converged, retrying"
                )));
            }
            drop(mgr);

            debug!("Readiness barrier: {}/{} parties ready", ready, expected);

            if ready >= expected {
                info!("All parties ready, proceeding to MPC execution");
                // Synchronization pause: give every party time to also
                // pass the barrier before any party creates a tunnel
                // proxy.  Without this, the fastest party sends Opens
                // to peers whose tunnel proxy doesn't exist yet,
                // causing silent message drops.
                tokio::time::sleep(std::time::Duration::from_secs(
                    config::MPC_POST_BARRIER_SETTLE_SECS,
                ))
                .await;
                break;
            }
            if barrier_start.elapsed() >= barrier_timeout {
                return Err(MarketError::Network(format!(
                    "MPC readiness barrier timed out: {ready}/{expected} parties ready after {barrier_timeout:?}"
                )));
            }

            tokio::select! {
                () = notify.notified() => continue,
                _ = tick.tick() => {}
            }

            // Re-broadcast every 3 ticks (~3s). MPC-route sends carry acks
            // that register the responder as ready, giving end-to-end confirmation.
            barrier_tick = barrier_tick.wrapping_add(1);
            if barrier_tick.is_multiple_of(3) {
                self.barrier_rebroadcast(
                    route_manager,
                    listing_key,
                    my_party_id,
                    bidders,
                    num_parties,
                    peer_route_blobs,
                    bid_record_keys,
                )
                .await;
            }
        }

        Ok(())
    }

    /// Build party maps (signers, blobs, live routes, pubkeys) for MPC execution.
    async fn build_party_maps(
        &self,
        bid_index: &BidIndex,
        seller_pubkey: &PublicKey,
        all_parties: &[PublicKey],
    ) -> MarketResult<MpcPartyState> {
        let listing_key = &bid_index.listing_key;
        let (bid_value, _) = self
            .bid_storage
            .get_bid(listing_key)
            .await
            .ok_or_else(|| MarketError::NotFound("Bid value not found in storage".into()))?;

        debug!("Bid value retrieved from local storage");

        // Build party_signers map from bid_index: party_id → signing_pubkey.
        let party_signers: HashMap<usize, [u8; 32]> = {
            let sorted = bid_index.sorted_bidders(seller_pubkey);
            sorted
                .iter()
                .enumerate()
                .filter_map(|(pid, pubkey)| {
                    bid_index
                        .bids
                        .iter()
                        .find(|b| &b.bidder == pubkey)
                        .map(|bid| (pid, bid.signing_pubkey))
                })
                .collect()
        };

        // Gather route blobs for tunnel proxy re-import support
        let party_blobs = {
            let managers = self.route_managers.lock().await;
            if let Some(mgr) = managers.get(listing_key) {
                let mgr = mgr.lock().await;
                let blobs = mgr.assemble_party_blobs(all_parties).await;
                drop(mgr);
                blobs
            } else {
                HashMap::new()
            }
        };

        // Refresh imported route handles right before tunnel proxy use
        // to ensure 5-minute LRU cache is fresh.
        let (live_routes, live_blobs) = {
            let managers = self.route_managers.lock().await;
            if let Some(mgr) = managers.get(listing_key) {
                let mgr = mgr.lock().await;
                mgr.refresh_routes().await;
                (
                    Some(mgr.received_routes.clone()),
                    Some(mgr.received_blobs.clone()),
                )
            } else {
                (None, None)
            }
        };

        // Build party_id → PublicKey mapping for live route lookups
        let party_pubkeys: HashMap<usize, PublicKey> = all_parties
            .iter()
            .enumerate()
            .map(|(pid, pk)| (pid, pk.clone()))
            .collect();

        Ok(MpcPartyState {
            bid_value,
            party_signers,
            party_blobs,
            live_routes,
            live_blobs,
            party_pubkeys,
        })
    }

    /// Parse MPC output and handle role-specific result (seller vs bidder).
    async fn process_mpc_result(
        &self,
        party_id: usize,
        process_output: &std::process::Output,
        listing_key: &RecordKey,
        all_parties: &[PublicKey],
        bid_index: &BidIndex,
    ) -> MarketResult<()> {
        let stdout = String::from_utf8_lossy(&process_output.stdout);
        let stderr = String::from_utf8_lossy(&process_output.stderr);
        info!(
            "MP-SPDZ execution completed (exit: {:?})",
            process_output.status.code()
        );
        if !stdout.is_empty() {
            debug!("STDOUT:\n{}", stdout);
        }
        if !stderr.is_empty() {
            warn!("STDERR:\n{}", stderr);
        }

        // Parse a machine-readable MPC result contract from stdout.
        let result_contract = if party_id == 0 {
            MpcResultContract::from_seller_stdout(&stdout)?
        } else {
            MpcResultContract::from_bidder_stdout(&stdout)?
        };

        if party_id == 0 {
            self.handle_seller_mpc_result(&result_contract, listing_key, all_parties, bid_index)
                .await;
        } else {
            self.handle_bidder_mpc_result(&result_contract, listing_key)
                .await;
        }

        Ok(())
    }

    /// Cleanup route manager for a listing
    pub async fn cleanup_route_manager(&self, listing_key: &RecordKey) {
        let key = listing_key.clone();
        let mut managers = self.route_managers.lock().await;
        if managers.remove(&key).is_some() {
            info!("Cleaned up route manager for listing {}", listing_key);
            // This role is finished with the session's MPC routes (loser
            // post-MPC, seller after key delivery, winner after key receipt):
            // now it is safe to ask the monitor to refresh the broadcast
            // route so relay nodes can't correlate this session with future
            // ones.
            self.needs_route_refresh
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Send a message to a specific party via their MPC route with retry logic.
    ///
    /// Looks up the target's route in the route manager for the given listing,
    /// then sends via `app_call`. Retries on transient failures until `timeout`.
    pub(crate) async fn send_via_mpc_route(
        &self,
        listing_key: &RecordKey,
        target_pubkey: &PublicKey,
        message_bytes: Vec<u8>,
        timeout: std::time::Duration,
        label: &str,
    ) -> MarketResult<()> {
        let start = std::time::Instant::now();
        let mut backoff = Backoff::for_sends();

        loop {
            let (route_manager, target_route) = {
                let route_manager = {
                    let managers = self.route_managers.lock().await;
                    managers.get(listing_key).cloned()
                };
                let Some(route_manager) = route_manager else {
                    if start.elapsed() >= timeout {
                        return Err(MarketError::Network(format!(
                            "{label}: route manager not found for listing {listing_key} after {timeout:?}"
                        )));
                    }
                    warn!(
                        "{}: route manager not found for listing {}, retrying",
                        label, listing_key
                    );
                    tokio::time::sleep(tokio::time::Duration::from_secs(
                        crate::config::WINNER_REVEAL_RETRY_SECS,
                    ))
                    .await;
                    continue;
                };

                let received_routes = {
                    let mgr = route_manager.lock().await;
                    mgr.received_routes.clone()
                };
                let route = received_routes.lock().await.get(target_pubkey).cloned();
                if let Some(route) = route {
                    (route_manager, route)
                } else {
                    if start.elapsed() >= timeout {
                        return Err(MarketError::NotFound(format!(
                            "{label}: target route not found for listing {listing_key} after {timeout:?}"
                        )));
                    }
                    warn!(
                        "{}: target route not found for listing {}, retrying",
                        label, listing_key
                    );
                    tokio::time::sleep(tokio::time::Duration::from_secs(
                        crate::config::WINNER_REVEAL_RETRY_SECS,
                    ))
                    .await;
                    continue;
                }
            };

            let routing_context = self.routing.control()?;

            match routing_context
                .app_call(Target::RouteId(target_route), message_bytes.clone())
                .await
            {
                Ok(_) => {
                    info!("{}: sent successfully via MPC route", label);
                    return Ok(());
                }
                Err(e) => {
                    let e = MarketError::from(e);
                    let route_invalid = e.is_route_invalid();
                    if !route_invalid && !e.is_transient() {
                        warn!("{label}: send failed with non-retryable error: {e}");
                        return Err(e);
                    }
                    if start.elapsed() >= timeout {
                        warn!("{label}: send failed within {timeout:?}: {e}");
                        return Err(e);
                    }
                    if route_invalid {
                        warn!("{label}: route invalid ({e}), re-importing and retrying");
                        Self::reimport_target_route(&self.api, &route_manager, target_pubkey).await;
                    } else {
                        warn!("{label}: transient send failure ({e}), retrying");
                    }
                    let remaining = timeout.saturating_sub(start.elapsed());
                    tokio::time::sleep(backoff.next_delay().min(remaining)).await;
                }
            }
        }
    }

    /// Re-import `target_pubkey`'s stored route blob and replace the cached
    /// route id, recovering from a dead or expired remote route.
    async fn reimport_target_route(
        api: &VeilidAPI,
        route_manager: &Arc<Mutex<MpcRouteManager>>,
        target_pubkey: &PublicKey,
    ) {
        let (routes, blobs) = {
            let mgr = route_manager.lock().await;
            (mgr.received_routes.clone(), mgr.received_blobs.clone())
        };
        let Some(blob) = blobs.lock().await.get(target_pubkey).cloned() else {
            warn!("No stored route blob for {target_pubkey}, cannot re-import");
            return;
        };
        match super::peer_routes::import_peer_route(api, blob) {
            Ok(route) => {
                routes.lock().await.insert(target_pubkey.clone(), route);
            }
            Err(e) => warn!("Failed to re-import route for {target_pubkey}: {e}"),
        }
    }

    /// Discover bids from DHT bid registry (n-party approach)
    pub async fn discover_bids_from_storage(
        &self,
        listing_key: &RecordKey,
        local_announcements: Option<&Vec<(PublicKey, RecordKey)>>,
    ) -> MarketResult<BidIndex> {
        info!("Discovering bids from DHT bid registry");

        let mut bid_index = BidIndex::new(listing_key.clone());
        let bid_ops = BidOperations::new(self.dht.clone());

        // Read bid registry from DHT
        let registry_data = self
            .dht
            .get_value_at_subkey(listing_key, subkeys::BID_ANNOUNCEMENTS, true)
            .await?;

        let mut bidder_list = if let Some(data) = registry_data {
            let registry = BidAnnouncementRegistry::from_bytes(&data)?;
            info!(
                "Found {} bidders in DHT bid registry",
                registry.announcements.len()
            );
            registry.announcements
        } else {
            info!("No DHT bid registry found, trying local announcements as fallback");

            if let Some(list) = local_announcements {
                info!("Found {} bidders in local announcements", list.len());
                list.iter()
                    .map(|(bidder, bid_record_key)| (bidder.clone(), bid_record_key.clone(), 0))
                    .collect()
            } else {
                info!("No local announcements found either");
                Vec::new()
            }
        };

        // Supplement with locally-received bid announcements that DHT hasn't
        // propagated yet.  Broadcast routes deliver messages within seconds
        // while DHT value propagation can lag behind, causing some nodes to
        // see fewer bids than actually exist.
        if let Some(local) = local_announcements {
            let dht_bidders: std::collections::HashSet<PublicKey> =
                bidder_list.iter().map(|(pk, _, _)| pk.clone()).collect();
            let extras: Vec<_> = local
                .iter()
                .filter(|(bidder, _)| !dht_bidders.contains(bidder))
                .map(|(bidder, bid_key)| (bidder.clone(), bid_key.clone(), 0))
                .collect();
            for extra in extras {
                info!(
                    "Adding locally-known bidder {} missing from DHT registry",
                    extra.0
                );
                bidder_list.push(extra);
            }
        }

        // Fetch each bidder's BidRecord from the DHT
        for (bidder, bid_record_key, _) in &bidder_list {
            info!(
                "Fetching bid record for bidder {} at {}",
                bidder, bid_record_key
            );

            match bid_ops.fetch_bid(bid_record_key).await {
                Ok(Some(bid_record)) => {
                    info!("Successfully fetched bid record for bidder {}", bidder);
                    bid_index.add_bid(bid_record);
                }
                Ok(None) => {
                    warn!(
                        "No bid record found for bidder {} at {}",
                        bidder, bid_record_key
                    );
                }
                Err(e) => {
                    warn!("Failed to fetch bid record for bidder {}: {}", bidder, e);
                }
            }
        }

        let fetched = bid_index.bids.len();
        let announced = bidder_list.len();
        info!(
            "Built BidIndex with {}/{} bids from DHT registry",
            fetched, announced
        );

        // All announced bids must be fetchable. A partial view causes parties
        // to disagree on the party count, running incompatible MPC programs
        // (e.g. auction_n-2 vs auction_n-3).  Return an error so the
        // monitoring loop retries after DHT propagation catches up.
        if fetched < announced {
            return Err(MarketError::NotFound(format!(
                "Only fetched {fetched}/{announced} bid records from DHT - retrying"
            )));
        }

        Ok(bid_index)
    }

    pub const fn my_node_id(&self) -> &PublicKey {
        &self.my_node_id
    }

    pub const fn bid_storage(&self) -> &BidStorage {
        &self.bid_storage
    }

    pub const fn dht(&self) -> &DHTOperations {
        &self.dht
    }
}

#[cfg(test)]
mod early_challenge_tests {
    use super::*;
    use crate::mocks::{make_test_public_key, make_test_record_key, OfflineVeilid};

    fn offline_orchestrator(veilid: &OfflineVeilid) -> MpcOrchestrator {
        MpcOrchestrator::new(
            veilid.api.clone(),
            DHTOperations::new(veilid.api.clone()),
            make_test_public_key(1),
            BidStorage::new(),
            0,
            SigningKey::from_bytes(&[9u8; 32]),
        )
    }

    #[tokio::test]
    async fn early_challenge_is_replayed_when_marked_winner() {
        let veilid = OfflineVeilid::start().await;
        let mpc = offline_orchestrator(&veilid);
        let listing = make_test_record_key(1);

        // Challenge arrives before our MP-SPDZ exited: buffered, not answered.
        assert!(!mpc.accept_or_buffer_challenge(&listing).await);
        // Our MPC result marks us winner: the buffered challenge is handed back.
        assert!(mpc.mark_expected_winner(&listing).await);
        // ...exactly once.
        assert!(!mpc.mark_expected_winner(&listing).await);
        // Later challenges are answered directly.
        assert!(mpc.accept_or_buffer_challenge(&listing).await);
        drop(mpc);
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn no_replay_without_challenge_and_clear_drops_buffer() {
        let veilid = OfflineVeilid::start().await;
        let mpc = offline_orchestrator(&veilid);
        let won = make_test_record_key(1);
        let lost = make_test_record_key(2);

        assert!(!mpc.mark_expected_winner(&won).await);

        assert!(!mpc.accept_or_buffer_challenge(&lost).await);
        mpc.clear_expected_winner(&lost).await;
        assert!(!mpc.mark_expected_winner(&lost).await);
        drop(mpc);
        veilid.shutdown().await;
    }
}
