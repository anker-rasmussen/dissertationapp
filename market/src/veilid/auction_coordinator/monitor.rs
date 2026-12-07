//! Background monitoring, route management, and auction-end orchestration.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};
use veilid_core::{
    PrivateSpec, RecordKey, RouteId, Sequencing, Stability, ValueSubkeyRangeSet, CRYPTO_KIND_VLD0,
};

use super::broadcast_route::{should_allocate, RouteChangeOutcome};
use super::wake::ChangeWaker;
use super::AuctionCoordinator;
use crate::config::{self, subkeys};
use crate::error::{MarketError, MarketResult};
use crate::marketplace::{BidIndex, PublicListing};
use crate::veilid::peer_routes::allocate_own_route;

/// Safety-net re-read interval while a DHT watch is installed (0.5.8
/// watches can lag on small networks, and never report our own writes).
const WATCH_FALLBACK_POLL: Duration = Duration::from_secs(5);
/// Re-read interval when no watch could be installed.
const UNWATCHED_POLL: Duration = Duration::from_secs(1);
/// With enough bids to run an auction, how long a quiet spell (no new
/// announcement) must last before the bid set counts as stable.
const STABLE_QUIET: Duration = Duration::from_secs(1);
/// Least delay before the first registry republish after publishing our
/// route, and the random spread on top of it.
const REGISTRY_SETTLE_MIN_DELAY: Duration = Duration::from_secs(1);
const REGISTRY_SETTLE_JITTER_MS: u64 = 5_000;
/// Nominal delays of the later republishes (each roughly double the last).
/// Together with the first delay the schedule ends about 3 minutes after
/// the route publish.
const REGISTRY_SETTLE_BACKOFF_SECS: [u64; 4] = [10, 20, 40, 80];
/// Random spread applied to each backoff delay, in percent either way.
const REGISTRY_SETTLE_BACKOFF_JITTER_PCT: u64 = 25;

/// Delays between the registry republishes that follow a route publish.
///
/// The first is 1-6 s, then roughly 10, 20, 40 and 80 s (each +/-25%), so
/// the schedule is bounded (under 3.2 minutes) and back-off is monotonic.
fn republish_delays(rng: &mut impl rand::Rng) -> Vec<Duration> {
    let first = REGISTRY_SETTLE_MIN_DELAY
        + Duration::from_millis(rng.gen_range(0..REGISTRY_SETTLE_JITTER_MS));
    let spread = REGISTRY_SETTLE_BACKOFF_JITTER_PCT;
    std::iter::once(first)
        .chain(REGISTRY_SETTLE_BACKOFF_SECS.iter().map(|&secs| {
            let pct = rng.gen_range(100 - spread..=100 + spread);
            Duration::from_millis(secs * 10 * pct)
        }))
        .collect()
}

impl AuctionCoordinator {
    /// Handle `VeilidUpdate::RouteChange`: drop a dead broadcast route (the
    /// monitor reallocates it), re-import dead remote routes and recreate
    /// dead own routes for all active MPC route managers.
    pub async fn handle_route_change(
        &self,
        dead_routes: Vec<veilid_core::RouteId>,
        dead_remote_routes: Vec<veilid_core::RouteId>,
    ) {
        if dead_routes.is_empty() && dead_remote_routes.is_empty() {
            return;
        }

        if !dead_routes.is_empty() {
            debug!("RouteChange: {} dead own routes", dead_routes.len());
        }
        if !dead_remote_routes.is_empty() {
            debug!(
                "RouteChange: {} dead remote routes",
                dead_remote_routes.len()
            );
        }

        let outcome = self.broadcast_route.lock().await.handle_route_change(
            &self.api,
            &dead_routes,
            &dead_remote_routes,
        );
        if outcome == RouteChangeOutcome::Dead {
            info!("Broadcast route died; monitor will allocate a replacement");
        }

        // Refresh route managers (MPC coordination routes)
        let mut new_route_blob: Option<Vec<u8>> = None;
        {
            let managers = self.mpc.route_managers().lock().await;
            for manager in managers.values() {
                let mut mgr = manager.lock().await;
                if !dead_remote_routes.is_empty() {
                    mgr.handle_dead_remote_routes(&dead_remote_routes).await;
                }
                if !dead_routes.is_empty() || !dead_remote_routes.is_empty() {
                    if let Some(blob) = mgr
                        .handle_dead_own_route(&dead_routes, &dead_remote_routes)
                        .await
                    {
                        new_route_blob = Some(blob.blob);
                    }
                }
            }
        }

        // Refresh MPC tunnel proxy routes whose handle was reported dead
        // (re-import only; nothing in flight is torn down).
        let all_dead: Vec<_> = dead_routes
            .iter()
            .chain(dead_remote_routes.iter())
            .cloned()
            .collect();
        let tunnels: Vec<_> = self
            .mpc
            .active_tunnel_proxies()
            .lock()
            .await
            .values()
            .cloned()
            .collect();
        for tunnel in &tunnels {
            tunnel.handle_dead_routes(&all_dead).await;
            if let Some(blob) = &new_route_blob {
                tunnel.broadcast_route_update(blob.clone()).await;
            }
        }
    }

    /// Allocate a new broadcast route and make it current, releasing the
    /// previous one (deferred while an MPC session still borrows it).
    async fn allocate_broadcast_route(&self) -> MarketResult<()> {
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

        info!(
            "Created broadcast private route: {} ({} bytes)",
            route_blob.route_id,
            route_blob.blob.len()
        );
        self.broadcast_route
            .lock()
            .await
            .replace(&self.api, route_blob);
        Ok(())
    }

    /// Register the current broadcast route blob in the master registry so
    /// that other nodes can send us messages via `Target::RouteId`.
    /// Returns the published route id (`None` if no route is allocated).
    async fn publish_broadcast_route(&self) -> MarketResult<Option<RouteId>> {
        let current = {
            let route = self.broadcast_route.lock().await;
            route.id().cloned().zip(route.blob().map(<[u8]>::to_vec))
        };
        let Some((route_id, blob)) = current else {
            return Ok(None);
        };
        self.registry_ops
            .lock()
            .await
            .register_route(&self.my_node_id.to_string(), blob)
            .await?;
        info!("Broadcast route {} registered in master registry", route_id);
        Ok(Some(route_id))
    }

    /// Republish the master registry on a bounded, backing-off schedule
    /// (see [`republish_delays`]), replacing any schedule already running.
    ///
    /// Right after attach some nodes have a partial routing table, so their
    /// DHT get/set fan-outs stop at a different cluster of storage nodes
    /// than well-connected nodes use. The registry value then splits in two
    /// and each side reads a consistent-looking value lacking the other
    /// side's routes, indefinitely. As in Kademlia, periodic republishing
    /// heals this once the routing table has filled in; the growing
    /// intervals keep the cost bounded.
    ///
    /// On a fresh network every node registers its route at nearly the same
    /// moment. Concurrent writes of the shared subkey at one sequence number
    /// can leave storage nodes holding different values while each writer is
    /// told it won; readers on either side then never see the other side's
    /// routes, and nobody writes again (bench: a peer route invisible for
    /// 60+ s). One more read-merge-write at a jittered time lands at a higher
    /// sequence number and carries the union of what that node can read.
    fn spawn_registry_settle(&self) {
        let ops = Arc::clone(&self.registry_ops);
        let token = self.shutdown.clone();
        let delays = republish_delays(&mut rand::thread_rng());
        let handle = tokio::spawn(async move {
            for delay in delays {
                tokio::select! {
                    () = token.cancelled() => return,
                    () = tokio::time::sleep(delay) => {}
                }
                if let Err(e) = ops.lock().await.republish().await {
                    debug!("Registry settle republish failed: {e}");
                }
            }
        });
        let previous = self
            .registry_settle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .replace(handle);
        if let Some(previous) = previous {
            previous.abort();
        }
    }

    /// Allocate and publish a broadcast route if none is allocated.
    async fn ensure_broadcast_route(&self) -> MarketResult<()> {
        if !self.has_broadcast_route().await {
            self.allocate_broadcast_route().await?;
            self.publish_broadcast_route().await?;
        }
        Ok(())
    }

    /// End MPC leases on the broadcast route whose session was cleaned up
    /// (route manager removed), releasing retired routes no longer borrowed.
    async fn end_broadcast_route_leases(&self) {
        let sessions: HashSet<RecordKey> = self
            .mpc
            .route_managers()
            .lock()
            .await
            .keys()
            .cloned()
            .collect();
        self.broadcast_route
            .lock()
            .await
            .end_leases(&self.api, |listing| sessions.contains(listing));
    }

    /// Start background deadline monitoring.
    #[allow(clippy::too_many_lines)]
    pub fn start_monitoring(self: Arc<Self>) {
        info!("Starting auction deadline monitor");
        let token = self.shutdown.clone();
        let monitor_self = self.clone();

        let handle = tokio::spawn(async move {
            // Every node independently opens/creates the deterministic master
            // registry on startup.  The key is derived from the shared network
            // keypair, so all nodes converge on the same DHT record without
            // needing a broadcast.
            match monitor_self.ensure_master_registry().await {
                Ok(key) => info!("Master registry ready at startup: {}", key),
                Err(e) => warn!("Failed to initialise master registry at startup: {}", e),
            }

            // Post-MPC unlinkability refresh requested but not yet done.
            let mut refresh_pending = false;
            // Broadcast route id last registered in the master registry.
            let mut published_route: Option<RouteId> = None;
            let mut auction_retries: HashMap<RecordKey, u32> = HashMap::new();

            let mut tick_count: u32 = 0;
            loop {
                tokio::select! {
                    () = token.cancelled() => {
                        info!("Auction monitor shutting down");
                        break;
                    }
                    () = tokio::time::sleep(tokio::time::Duration::from_secs(config::MONITOR_POLL_INTERVAL_SECS)) => {}
                }
                tick_count = tick_count.wrapping_add(1);

                monitor_self.end_broadcast_route_leases().await;

                // The MPC orchestrator sets this flag once a session's route
                // manager is cleaned up: a fresh broadcast route keeps relay
                // nodes from linking the next auction to this one.  There is
                // no periodic refresh; Veilid tests our allocated routes and
                // reports dead ones via RouteChange (see handle_route_change).
                refresh_pending |= monitor_self.mpc.take_needs_route_refresh();
                let has_route = monitor_self.has_broadcast_route().await;
                let mpc_active = monitor_self.mpc.has_active_auctions().await;
                if should_allocate(has_route, refresh_pending, mpc_active) {
                    if has_route {
                        info!("MPC finished - refreshing broadcast route");
                    }
                    match monitor_self.allocate_broadcast_route().await {
                        Ok(()) => refresh_pending = false,
                        Err(e) => {
                            warn!("Broadcast route not ready yet (tick {}): {}", tick_count, e);
                        }
                    }
                } else if refresh_pending {
                    debug!(
                        "Deferring broadcast route refresh at tick {} while MPC is active",
                        tick_count
                    );
                }

                let current_route = monitor_self.broadcast_route.lock().await.id().cloned();
                if current_route.is_some() && current_route != published_route {
                    match monitor_self.publish_broadcast_route().await {
                        Ok(id) => {
                            published_route = id;
                            monitor_self.spawn_registry_settle();
                        }
                        Err(e) => {
                            warn!(
                                "Failed to publish broadcast route (tick {}): {}",
                                tick_count, e
                            );
                        }
                    }
                }

                // Re-broadcast registry key for late joiners:
                // every tick for the first 12 ticks (~60s), then every 6th tick (~30s)
                let should_broadcast = tick_count <= 12 || tick_count.is_multiple_of(6);
                if should_broadcast {
                    if let Err(e) = monitor_self.broadcast_registry_announcement().await {
                        debug!("Periodic registry broadcast failed: {}", e);
                    }
                }

                // Retry any bid announcements that failed due to missing routes
                if current_route.is_some() {
                    monitor_self.retry_pending_bid_announcements().await;
                }

                let mut expired: Vec<_> = monitor_self.logic.get_expired_listings().await;

                // Sort deterministically by key so ALL nodes process auctions
                // in the same order.  This prevents the inter-node deadlock
                // where Node A blocks on Listing A (waiting for B) while
                // Node B blocks on Listing B (waiting for A).
                expired.sort_by(|(a, _), (b, _)| a.cmp(b));

                for (key, listing) in expired {
                    // Atomically check-and-mark: skip if already being handled.
                    if !monitor_self.mpc.try_mark_auction_active(&key).await {
                        continue;
                    }

                    // Enforce per-listing retry limit.
                    let count = auction_retries.entry(key.clone()).or_insert(0);
                    *count += 1;
                    if *count > config::MAX_AUCTION_RETRIES {
                        error!(
                            "Giving up on auction '{}' after {} attempts",
                            listing.title, count
                        );
                        monitor_self.logic.unwatch_listing(&key).await;
                        auction_retries.remove(&key);
                        monitor_self.mpc.mark_auction_inactive(&key).await;
                        continue;
                    }

                    info!(
                        "Auction deadline reached for listing '{}' (attempt {})",
                        listing.title, count
                    );

                    match monitor_self
                        .handle_auction_end_wrapper(&key, &listing)
                        .await
                    {
                        Ok(()) => {
                            auction_retries.remove(&key);
                            monitor_self.logic.unwatch_listing(&key).await;
                            // The seller's app_call normally delivers our key;
                            // if it does not, fetch the sealed copy it
                            // published to the listing.
                            if monitor_self.mpc.is_expected_winner(&key).await {
                                monitor_self.spawn_sealed_key_recovery(key.clone());
                            }
                        }
                        Err(e) => {
                            error!(
                                "Failed to handle auction end for '{}': {} (will retry)",
                                listing.title, e
                            );
                        }
                    }
                    monitor_self.mpc.mark_auction_inactive(&key).await;
                }
            }
        });

        // Store the handle for potential awaiting on shutdown.
        // Use unwrap_or_else to handle poisoned mutex gracefully.
        match self.monitor_handle.lock() {
            Ok(mut guard) => *guard = Some(handle),
            Err(poisoned) => *poisoned.into_inner() = Some(handle),
        }
    }

    /// Wrapper that prepares data for MpcOrchestrator::handle_auction_end
    async fn handle_auction_end_wrapper(
        &self,
        listing_key: &RecordKey,
        listing: &PublicListing,
    ) -> MarketResult<()> {
        // Check if we have a bid for this listing
        if !self.mpc.bid_storage().has_bid(listing_key).await {
            info!("We didn't bid on this listing, skipping MPC");
            return Ok(());
        }

        let our_bid_key = self
            .mpc
            .bid_storage()
            .get_bid_key(listing_key)
            .await
            .ok_or_else(|| MarketError::NotFound("Bid key not found in storage".into()))?;

        info!("We bid on this listing, our bid record: {}", our_bid_key);

        // Retry any bid announcements that failed earlier (e.g. no peer routes
        // existed when the bid was placed).
        self.retry_pending_bid_announcements().await;

        let bid_index = self.stabilize_bids(listing_key).await?;

        // Ensure we have a broadcast route published before MPC route exchange.
        // Avoid forced re-allocation here to reduce route churn during exchange.
        if let Err(e) = self.ensure_broadcast_route().await {
            warn!("Failed to create broadcast route before MPC: {}", e);
        }

        let expected_peer_routes = bid_index.bids.len().saturating_sub(1);
        let peer_route_blobs = self
            .wait_for_peer_routes(listing_key, expected_peer_routes)
            .await;

        // Lend our broadcast route to the MPC session as its receive route.
        // The route manager marks it as "borrowed" so it never releases it;
        // the lease keeps it allocated across a broadcast refresh until the
        // session's route manager is cleaned up.
        let broadcast_route = self
            .broadcast_route
            .lock()
            .await
            .lease(&self.api, listing_key);

        self.mpc
            .handle_auction_end(
                listing_key,
                bid_index,
                &listing.title,
                &peer_route_blobs,
                &listing.seller,
                broadcast_route.as_ref(),
            )
            .await
    }

    /// Discover the listing's bids, re-reading for up to
    /// [`config::BID_DISCOVERY_STABILIZATION_SECS`] so late announcements
    /// are picked up.
    ///
    /// Re-reads when the listing's announcement subkey changes or we receive
    /// an announcement ourselves, else every [`WATCH_FALLBACK_POLL`]
    /// (every [`UNWATCHED_POLL`] without a watch).  Once at least two bids
    /// are known it re-reads after a [`STABLE_QUIET`] window at the latest
    /// and stops as soon as a re-read finds nothing new.
    async fn stabilize_bids(&self, listing_key: &RecordKey) -> MarketResult<BidIndex> {
        let start = Instant::now();
        let deadline = start + Duration::from_secs(config::BID_DISCOVERY_STABILIZATION_SECS);
        // Subscribe before the first read so no change slips in between.
        let mut waker = ChangeWaker::watching(
            &self.dht,
            listing_key,
            ValueSubkeyRangeSet::single(subkeys::BID_ANNOUNCEMENTS),
        )
        .await
        .with_signal(self.bid_announced.subscribe());

        let local = self.logic.get_bid_announcements(listing_key).await;
        let mut best = self
            .mpc
            .discover_bids_from_storage(listing_key, local.as_ref())
            .await?;

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let pause = if best.bids.len() >= 2 {
                STABLE_QUIET
            } else if waker.is_watching() {
                WATCH_FALLBACK_POLL
            } else {
                UNWATCHED_POLL
            };
            waker.wait(pause.min(remaining)).await;

            let local = self.logic.get_bid_announcements(listing_key).await;
            match self
                .mpc
                .discover_bids_from_storage(listing_key, local.as_ref())
                .await
            {
                Ok(fresh) if fresh.bids.len() > best.bids.len() => {
                    info!(
                        "Bid stabilization: {} → {} bids after {:?}",
                        best.bids.len(),
                        fresh.bids.len(),
                        start.elapsed()
                    );
                    best = fresh;
                }
                // At least two parties and nothing new: stable.
                Ok(_) if best.bids.len() >= 2 => break,
                Ok(_) => {}
                Err(e) => debug!("Bid stabilization DHT read error: {}, retrying", e),
            }
        }
        Ok(best)
    }

    /// Fetch peer route blobs for MPC route broadcasting, waiting up to
    /// [`config::PEER_ROUTE_WAIT_SECS`] for `expected` peers to publish
    /// theirs so party 0 doesn't start with an empty view.
    ///
    /// Re-reads the master registry when it changes, else every
    /// [`WATCH_FALLBACK_POLL`] (every [`UNWATCHED_POLL`] without a watch),
    /// and once more at the deadline.
    async fn wait_for_peer_routes(
        &self,
        listing_key: &RecordKey,
        expected: usize,
    ) -> Vec<(String, Vec<u8>)> {
        let max_wait = Duration::from_secs(config::PEER_ROUTE_WAIT_SECS);
        let deadline = Instant::now() + max_wait;
        let registry = self.registry_ops.lock().await.master_registry_key();
        let mut waker = match registry {
            Some(key) => ChangeWaker::watching(&self.dht, &key, ValueSubkeyRangeSet::full()).await,
            None => ChangeWaker::default(),
        };
        let poll = if waker.is_watching() {
            WATCH_FALLBACK_POLL
        } else {
            UNWATCHED_POLL
        };

        loop {
            let blobs = self
                .registry_ops
                .lock()
                .await
                .fetch_route_blobs(&self.my_node_id.to_string())
                .await
                .unwrap_or_default();

            let found = blobs.len();
            if found >= expected {
                info!(
                    "Found {found}/{expected} peer route blobs before MPC for listing {}",
                    listing_key
                );
                return blobs;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                warn!(
                    "Proceeding with {found}/{expected} peer route blobs after {:?} wait for listing {}",
                    max_wait, listing_key
                );
                return blobs;
            }
            waker.wait(poll.min(remaining)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn republish_delays_are_bounded_and_back_off() {
        for _ in 0..200 {
            let d = republish_delays(&mut rand::thread_rng());
            assert_eq!(d.len(), 1 + REGISTRY_SETTLE_BACKOFF_SECS.len());
            assert!(d[0] >= REGISTRY_SETTLE_MIN_DELAY);
            assert!(
                d[0] < REGISTRY_SETTLE_MIN_DELAY + Duration::from_millis(REGISTRY_SETTLE_JITTER_MS)
            );
            // Jitter ranges of consecutive backoff steps do not overlap.
            assert!(d.windows(2).all(|w| w[0] < w[1]));
            for (delay, secs) in d[1..].iter().zip(REGISTRY_SETTLE_BACKOFF_SECS) {
                assert!(*delay >= Duration::from_millis(secs * 750));
                assert!(*delay <= Duration::from_millis(secs * 1250));
            }
            assert!(d.iter().sum::<Duration>() < Duration::from_secs(200));
        }
    }
}
