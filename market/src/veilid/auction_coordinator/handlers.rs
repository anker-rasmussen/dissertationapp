//! Auction message handlers for each `AuctionMessage` variant.

use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};
use veilid_core::{PublicKey, RecordKey, RouteBlob, ValueSubkeyRangeSet};

use super::wake::ChangeWaker;
use super::{AuctionCoordinator, BufferedMpcSignal};
use crate::config::{now_unix, subkeys};
use crate::error::{MarketError, MarketResult};
use crate::traits::DhtStore;

use super::super::bid_announcement::{AuctionMessage, BidAnnouncementRegistry};
use super::super::dht::{DHTOperations, OwnedDHTRecord};
use super::super::identity::identity_signer;
use super::super::key_delivery;
use super::super::listing_ops::ListingOperations;
use super::super::mpc_orchestrator::{AuctionPhase, MpcOrchestrator};
use super::super::registry::RegistryOperations;
use tokio::sync::Mutex;

/// How long the expected winner waits for the seller's app_call to deliver
/// the content key before also watching the listing for the sealed copy.
const KEY_RECOVERY_GRACE: Duration = Duration::from_secs(5);
/// How long, after the grace period, the winner waits for the sealed copy
/// (the seller publishes it only after verifying our reveal).
const KEY_RECOVERY_TIMEOUT: Duration = Duration::from_mins(2);
/// Safety-net re-read interval while watching for the sealed copy.
const KEY_RECOVERY_FALLBACK_POLL: Duration = Duration::from_secs(10);

impl AuctionCoordinator {
    pub(super) async fn handle_bid_announcement(
        &self,
        listing_key: RecordKey,
        bidder: PublicKey,
        bid_record_key: RecordKey,
        timestamp: u64,
        signer: [u8; 32],
    ) -> MarketResult<()> {
        info!(
            "Received bid announcement for listing {} from bidder {}",
            listing_key, bidder
        );

        if self.logic.is_bid_announcement_too_late(&listing_key).await {
            warn!("Rejecting bid announcement for listing {listing_key} from {bidder}: auction closed");
            return Ok(());
        }

        if !self
            .validate_bid_announcement_signer(&listing_key, &bidder, &bid_record_key, signer)
            .await?
        {
            return Ok(());
        }

        // Delegate local announcement tracking to AuctionLogic
        self.logic
            .register_bid_announcement(&listing_key, bidder.clone(), bid_record_key.clone())
            .await;

        // If we own this listing, update DHT bid registry
        let record = {
            let owned = self.owned_listings.lock().await;
            owned.get(&listing_key).cloned()
        };
        if let Some(record) = record {
            info!("We own this listing, updating DHT bid registry");
            let _guard = self.bid_registry_lock.lock().await;

            self.dht
                .read_modify_write_subkey(&record, subkeys::BID_ANNOUNCEMENTS, |existing| {
                    let (bytes, count) = BidAnnouncementRegistry::add_to_encoded(
                        existing,
                        bidder.clone(),
                        bid_record_key.clone(),
                        timestamp,
                    )?;
                    info!(
                        "Updated DHT bid registry for listing {}, now has {} announcements",
                        listing_key, count
                    );
                    Ok(bytes)
                })
                .await?;
        }
        Ok(())
    }

    pub(super) async fn handle_winner_decryption_request(
        &self,
        listing_key: RecordKey,
        claimed_winner: PublicKey,
        signer: [u8; 32],
    ) -> MarketResult<()> {
        info!(
            "Received WinnerDecryptionRequest (challenge) for listing {}",
            listing_key
        );

        if claimed_winner != self.my_node_id {
            debug!(
                "Ignoring WinnerDecryptionRequest for different winner {}",
                claimed_winner
            );
            return Ok(());
        }

        let Some(expected_seller_signer) =
            self.seller_signing_key_for_listing(&listing_key).await?
        else {
            warn!("Rejecting challenge for listing {listing_key}: seller signing key not found");
            return Ok(());
        };
        if expected_seller_signer != signer {
            warn!("Rejecting challenge for listing {listing_key}: signer does not match seller");
            return Ok(());
        }

        if !self.mpc.accept_or_buffer_challenge(&listing_key).await {
            // Our MP-SPDZ may not have exited yet.  The seller already gets
            // its ACK and will not re-send, so the challenge is buffered and
            // answered from mark_expected_winner once we know we won.
            info!("Buffering challenge for listing {listing_key}: not (yet) the expected winner");
            return Ok(());
        }
        info!("Challenge accepted for listing {listing_key}: node is expected winner");

        // Detached: this handler runs in the sequential update dispatcher and
        // the send blocks on an app_call round trip. Sending inline deadlocks
        // with the seller (whose own dispatcher is blocked sending us the
        // decryption key) until both sides' RPC timeouts fire, adding a
        // constant ~20s to every auction.
        let mpc = Arc::clone(&self.mpc);
        tokio::spawn(async move {
            if let Err(e) = mpc.send_bid_reveal_to_seller(&listing_key).await {
                error!("Failed responding to challenge for listing {listing_key}: {e}");
            }
        });
        Ok(())
    }

    pub(super) async fn handle_decryption_hash_transfer(
        &self,
        listing_key: RecordKey,
        winner: PublicKey,
        decryption_hash: String,
        signer: [u8; 32],
    ) -> MarketResult<()> {
        info!(
            "Received decryption hash transfer for listing {} (winner: {})",
            listing_key, winner
        );

        let Some(expected_seller_signer) =
            self.seller_signing_key_for_listing(&listing_key).await?
        else {
            warn!(
                "Rejecting decryption transfer for listing {listing_key}: seller signing key not found"
            );
            return Ok(());
        };
        if expected_seller_signer != signer {
            warn!(
                "Rejecting decryption transfer for listing {listing_key}: signer does not match seller"
            );
            return Ok(());
        }

        self.accept_sealed_key(listing_key, winner, &decryption_hash)
            .await
    }

    /// Accept a seller-authenticated `DecryptionHashTransfer` (fast path or
    /// recovered from the DHT): if we are the winner, open the HPKE-sealed
    /// content key and store it.  `sealed_hex` is the transfer's
    /// `decryption_hash` field, which carries the sealed blob hex-encoded.
    async fn accept_sealed_key(
        &self,
        listing_key: RecordKey,
        winner: PublicKey,
        sealed_hex: &str,
    ) -> MarketResult<()> {
        if winner == self.my_node_id {
            if self.get_decryption_key(&listing_key).await.is_some() {
                debug!("Already hold the content key for listing {listing_key}");
                return Ok(());
            }
            let content_key = match self.open_sealed_key(&listing_key, sealed_hex).await {
                Ok(key) => key,
                Err(e) => {
                    warn!("Rejecting sealed content key for listing {listing_key}: {e}");
                    return Ok(());
                }
            };
            self.logic
                .process_decryption_transfer(listing_key.clone(), winner, content_key)
                .await?;
            self.mpc.clear_expected_winner(&listing_key).await;
            self.mpc.cleanup_route_manager(&listing_key).await;
        } else {
            debug!("Sealed content key for listing {listing_key} is for {winner}, not us");
        }
        self.mpc
            .set_auction_phase(&listing_key, AuctionPhase::Completed)
            .await;
        Ok(())
    }

    /// Open a hex-encoded sealed content key addressed to us.
    async fn open_sealed_key(
        &self,
        listing_key: &RecordKey,
        sealed_hex: &str,
    ) -> MarketResult<String> {
        let sealed = hex::decode(sealed_hex)
            .map_err(|e| MarketError::Validation(format!("sealed content key is not hex: {e}")))?;
        let opened = key_delivery::open_content_key(
            &self.api,
            listing_key,
            &self.my_node_id,
            &self.signing_key,
            &sealed,
        )
        .await?;
        String::from_utf8(opened)
            .map_err(|e| MarketError::Validation(format!("content key is not UTF-8: {e}")))
    }

    /// Winner-side durable path: recover the sealed content key from the
    /// listing's [`subkeys::SEALED_CONTENT_KEY`] when the app_call never
    /// arrived (route died, winner was offline).
    ///
    /// Reads the subkey whenever it changes (DHT watch), at least every
    /// [`key_delivery::SEALED_KEY_POLL_INTERVAL`], for up to
    /// `SEALED_KEY_POLL_ATTEMPTS` intervals, and stops early once the key
    /// is held.  Returns whether we hold the content key afterwards.
    pub async fn recover_sealed_key(&self, listing_key: &RecordKey) -> MarketResult<bool> {
        let interval = key_delivery::SEALED_KEY_POLL_INTERVAL;
        self.recover_sealed_key_from(
            &self.dht,
            listing_key,
            Duration::ZERO,
            interval * key_delivery::SEALED_KEY_POLL_ATTEMPTS,
            interval,
        )
        .await
    }

    /// Spawn [`Self::recover_sealed_key`]'s watch-driven wait for a listing
    /// we expect to have won, unless one is already running for it.
    ///
    /// Waits [`KEY_RECOVERY_GRACE`] first so the app_call fast path can
    /// deliver, then up to [`KEY_RECOVERY_TIMEOUT`] for the seller to
    /// publish the sealed key.  Runs detached: never blocks the caller (the
    /// monitor loop or the update dispatcher).
    pub(super) fn spawn_sealed_key_recovery(self: &Arc<Self>, listing_key: RecordKey) {
        if !self.key_recoveries.lock().insert(listing_key.clone()) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let recovered = tokio::select! {
                () = this.shutdown.cancelled() => None,
                result = this.recover_sealed_key_from(
                    &this.dht,
                    &listing_key,
                    KEY_RECOVERY_GRACE,
                    KEY_RECOVERY_TIMEOUT,
                    KEY_RECOVERY_FALLBACK_POLL,
                ) => Some(result),
            };
            match recovered {
                Some(Ok(true)) => debug!("Holding the content key for listing {listing_key}"),
                Some(Ok(false)) => {
                    warn!(
                        "No content key for listing {listing_key} after {KEY_RECOVERY_TIMEOUT:?}"
                    );
                }
                Some(Err(e)) => warn!("Sealed key recovery for listing {listing_key} failed: {e}"),
                None => {}
            }
            this.key_recoveries.lock().remove(&listing_key);
        });
    }

    /// Wait `grace`, then read the listing's sealed-key subkey on every
    /// change and at least every `poll` until the key is held or `timeout`
    /// (counted after the grace) passes.
    async fn recover_sealed_key_from<D: DhtStore>(
        &self,
        dht: &D,
        listing_key: &RecordKey,
        grace: Duration,
        timeout: Duration,
        poll: Duration,
    ) -> MarketResult<bool> {
        // Subscribe first: a publish during the grace period wakes the
        // first wait instead of being missed.
        let mut waker = ChangeWaker::watching(
            dht,
            listing_key,
            ValueSubkeyRangeSet::single(subkeys::SEALED_CONTENT_KEY),
        )
        .await;
        tokio::time::sleep(grace).await;
        let deadline = Instant::now() + timeout;

        let done = || async { self.get_decryption_key(listing_key).await.is_some() };
        loop {
            let stored =
                key_delivery::poll_sealed_transfer(dht, listing_key, 1, Duration::ZERO, done).await;
            if let Some(stored) = stored {
                return self.accept_stored_transfer(dht, listing_key, &stored).await;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if done().await || remaining.is_zero() {
                return Ok(self.get_decryption_key(listing_key).await.is_some());
            }
            waker.wait(poll.min(remaining)).await;
        }
    }

    /// Authenticate a stored sealed-key transfer and accept it.
    async fn accept_stored_transfer<D: DhtStore>(
        &self,
        dht: &D,
        listing_key: &RecordKey,
        stored: &[u8],
    ) -> MarketResult<bool> {
        let (message, signer) = AuctionMessage::from_signed_bytes(stored)?;
        let AuctionMessage::DecryptionHashTransfer {
            listing_key: sealed_for,
            winner,
            decryption_hash,
            ..
        } = message
        else {
            return Err(MarketError::Validation(format!(
                "listing {listing_key}: sealed-key subkey holds an unexpected message"
            )));
        };
        if sealed_for != *listing_key {
            return Err(MarketError::Validation(format!(
                "listing {listing_key}: sealed-key subkey names listing {sealed_for}"
            )));
        }

        // Same authentication as the app_call path: the seller's identity
        // signs the transfer (record ownership alone is not the seller).
        let listing = ListingOperations::new(dht.clone())
            .get_listing(listing_key)
            .await?;
        let expected = listing.and_then(|l| identity_signer(&l.seller));
        if expected != Some(signer) {
            warn!(
                "Rejecting stored sealed key for listing {listing_key}: not signed by the seller"
            );
            return Ok(false);
        }

        self.accept_sealed_key(sealed_for, winner, &decryption_hash)
            .await?;
        Ok(self.get_decryption_key(listing_key).await.is_some())
    }

    pub(super) async fn handle_mpc_route_announcement(
        &self,
        listing_key: RecordKey,
        party_pubkey: PublicKey,
        route_blob: RouteBlob,
        signer: [u8; 32],
    ) -> MarketResult<()> {
        info!(
            "Received MPC route announcement for listing {} from party {}",
            listing_key, party_pubkey
        );

        let Some(expected_signer) = self
            .expected_bidder_signing_key(&listing_key, &party_pubkey)
            .await?
        else {
            warn!(
                "Rejecting MPC route announcement for listing {listing_key}: signer binding not found for party {party_pubkey}"
            );
            return Ok(());
        };
        if expected_signer != signer {
            warn!(
                "Rejecting MPC route announcement for listing {listing_key}: signer mismatch for party {party_pubkey}"
            );
            return Ok(());
        }

        let manager = {
            let managers = self.mpc.route_managers().lock().await;
            managers.get(&listing_key).cloned()
        };

        if let Some(manager) = manager {
            manager
                .lock()
                .await
                .register_route_announcement(party_pubkey, route_blob)
                .await?;
        } else {
            debug!(
                "Buffering MPC route announcement for unwatched auction {}",
                listing_key
            );
            self.buffer_mpc_signal(
                listing_key,
                BufferedMpcSignal::RouteAnnouncement {
                    party_pubkey,
                    route_blob,
                    received_at: now_unix(),
                },
            )
            .await;
        }
        Ok(())
    }

    pub(super) async fn handle_mpc_ready(
        &self,
        listing_key: RecordKey,
        party_pubkey: PublicKey,
        num_parties: u32,
        timestamp: u64,
        signer: [u8; 32],
    ) -> MarketResult<bool> {
        info!(
            "Received MpcReady for listing {} from party {}",
            listing_key, party_pubkey
        );

        let Some(expected_signer) = self
            .expected_bidder_signing_key(&listing_key, &party_pubkey)
            .await?
        else {
            warn!(
                "Rejecting MpcReady for listing {listing_key}: signer binding not found for party {party_pubkey}"
            );
            return Ok(false);
        };
        if expected_signer != signer {
            warn!(
                "Rejecting MpcReady for listing {listing_key}: signer mismatch for party {party_pubkey}"
            );
            return Ok(false);
        }

        let manager = {
            let managers = self.mpc.route_managers().lock().await;
            managers.get(&listing_key).cloned()
        };

        if let Some(manager) = manager {
            manager
                .lock()
                .await
                .register_ready(party_pubkey, num_parties, timestamp)
                .await;
            Ok(true)
        } else {
            debug!("Buffering MpcReady for unwatched auction {}", listing_key);
            self.buffer_mpc_signal(
                listing_key,
                BufferedMpcSignal::Ready {
                    party_pubkey,
                    num_parties,
                    timestamp,
                    received_at: now_unix(),
                },
            )
            .await;
            Ok(false)
        }
    }

    pub(super) async fn handle_winner_bid_reveal(
        &self,
        listing_key: RecordKey,
        winner: PublicKey,
        bid_value: u64,
        nonce: [u8; 32],
        signer: [u8; 32],
    ) -> MarketResult<()> {
        info!(
            "Received WinnerBidReveal for listing {} from winner {}",
            listing_key, winner
        );

        let Some(expected_signer) = self
            .expected_bidder_signing_key(&listing_key, &winner)
            .await?
        else {
            warn!(
                "Rejecting WinnerBidReveal for listing {listing_key}: signer binding not found for winner {winner}"
            );
            return Ok(());
        };
        if expected_signer != signer {
            warn!(
                "Rejecting WinnerBidReveal for listing {listing_key}: signer mismatch for winner {winner}"
            );
            return Ok(());
        }

        let verified = self
            .mpc
            .verify_winner_reveal(&listing_key, &winner, bid_value, &nonce)
            .await;

        // Store verification result; only the first success delivers the key
        // (duplicate reveals arrive after cleanup_route_manager already ran).
        let deliver_key = {
            let mut verifications = self.mpc.pending_verifications().lock().await;
            if let Some(state) = verifications.get_mut(&listing_key) {
                state.record_verification(verified)
            } else {
                warn!(
                    "No pending verification entry for listing {} - result dropped",
                    listing_key
                );
                false
            }
        };

        if verified && !deliver_key {
            debug!(
                "Duplicate WinnerBidReveal for listing {} - key already being delivered",
                listing_key
            );
        } else if verified {
            info!(
                "Winner bid VERIFIED for listing {} - sending decryption key immediately",
                listing_key
            );

            // The decryption key is stored locally by the seller when they create the listing.
            // It is only ever published HPKE-sealed to the verified winner.
            match self.get_decryption_key(&listing_key).await {
                Some(dec_key) => {
                    // Detached: sending inline from the update dispatcher
                    // deadlocks with the winner (whose dispatcher is blocked
                    // awaiting this handler's app_call reply) until both RPC
                    // timeouts fire (~20s per auction).
                    let mpc = Arc::clone(&self.mpc);
                    let dht = self.dht.clone();
                    let record = self.owned_listings.lock().await.get(&listing_key).cloned();
                    let listing_key = listing_key.clone();
                    let winner = winner.clone();
                    tokio::spawn(async move {
                        deliver_sealed_key(
                            &mpc,
                            &dht,
                            record.as_ref(),
                            &listing_key,
                            &winner,
                            &dec_key,
                        )
                        .await;
                    });
                }
                None => {
                    warn!(
                        "Decryption key not found locally for listing {}",
                        listing_key
                    );
                }
            }
        } else {
            warn!(
                "Winner bid verification FAILED for listing {} - withholding decryption key",
                listing_key
            );
        }
        Ok(())
    }

    pub(super) async fn handle_seller_registration(
        &self,
        seller_pubkey: PublicKey,
        catalog_key: RecordKey,
        signer: [u8; 32],
    ) -> MarketResult<()> {
        // Only the seller itself may register its pubkey: the envelope signer
        // must be that identity's own key.  Otherwise the first node to claim
        // a victim's pubkey would squat its registry slot and signing key.
        if !super::super::identity::signer_is_identity(&seller_pubkey, &signer) {
            warn!("Rejecting SellerRegistration for {seller_pubkey}: signer is not that identity");
            return Ok(());
        }

        let signing_hex = hex::encode(signer);
        info!(
            "Received SellerRegistration from {} with catalog {} (signer: {})",
            seller_pubkey, catalog_key, signing_hex
        );

        // Registering needs the registry lock and a DHT flush, which can take
        // seconds while another registry operation is in flight. The sender
        // only waits for our ACK, so queue the entry (cheap) and register it
        // off the reply path; a slow reply stalls the sender's broadcast loop.
        self.pending_seller_registrations.lock().await.push((
            seller_pubkey,
            catalog_key,
            signing_hex,
        ));
        self.spawn_seller_registration_drain();
        Ok(())
    }

    /// Register buffered SellerRegistrations in the background once the
    /// master registry key is known (no-op until then: a RegistryAnnouncement
    /// or our own startup open sets the key and drains again).
    fn spawn_seller_registration_drain(&self) {
        let registry_ops = Arc::clone(&self.registry_ops);
        let pending = Arc::clone(&self.pending_seller_registrations);
        tokio::spawn(async move {
            drain_pending_seller_registrations(&registry_ops, &pending).await;
        });
    }

    pub(super) async fn handle_registry_announcement(
        &self,
        registry_key: RecordKey,
    ) -> MarketResult<()> {
        // Phase 1: set the key (short lock scope, no .await inside)
        let should_replay = {
            let mut ops = self.registry_ops.lock().await;
            let existing = ops.master_registry_key();
            if existing.is_none() {
                if ops.set_master_registry_key(registry_key.clone()) {
                    drop(ops);
                    info!(
                        "Received RegistryAnnouncement, set master registry key: {}",
                        registry_key
                    );
                    true
                } else {
                    false
                }
            } else if existing.as_ref() == Some(&registry_key) {
                debug!("Received duplicate RegistryAnnouncement, ignoring");
                false
            } else {
                debug!(
                    "Received RegistryAnnouncement with different key {}, keeping first-write-wins key",
                    registry_key
                );
                false
            }
        };

        // Phase 2: seed the local replica from the DHT and drain buffered
        // SellerRegistrations. Both are DHT round-trips under the registry
        // lock, so run them off the AppCall reply path.
        if should_replay {
            let registry_ops = Arc::clone(&self.registry_ops);
            let pending = Arc::clone(&self.pending_seller_registrations);
            tokio::spawn(async move {
                if let Err(e) = registry_ops.lock().await.fetch_registry(true).await {
                    warn!("Failed to seed local replica from DHT: {}", e);
                }
                drain_pending_seller_registrations(&registry_ops, &pending).await;
            });
        } else {
            // The key may have been set by our own startup open after a
            // SellerRegistration was buffered; peers re-announce periodically,
            // so use that as the retry tick for anything still buffered.
            self.spawn_seller_registration_drain();
        }
        Ok(())
    }
}

/// Seller side of key delivery for a verified winner.
///
/// Seals the content key to the winner, then concurrently publishes the
/// signed transfer to the listing's sealed-key subkey (durable path) and
/// sends it over the winner's MPC route (fast path).  If the app_call fails,
/// the verification is reset so a re-sent reveal retries the fast path; the
/// auction completes once either path succeeded.
async fn deliver_sealed_key(
    mpc: &MpcOrchestrator,
    dht: &DHTOperations,
    record: Option<&OwnedDHTRecord>,
    listing_key: &RecordKey,
    winner: &PublicKey,
    content_key: &str,
) {
    let transfer = match mpc
        .sealed_key_transfer(listing_key, winner, content_key)
        .await
    {
        Ok(transfer) => transfer,
        Err(e) => {
            error!("Failed to seal content key for listing {listing_key}: {e}");
            reset_verification(mpc, listing_key).await;
            return;
        }
    };

    let publish = async {
        let record = record.ok_or_else(|| {
            MarketError::NotFound(format!("owned record for listing {listing_key}"))
        })?;
        dht.set_value_at_subkey(record, subkeys::SEALED_CONTENT_KEY, transfer.clone())
            .await
    };
    let (published, sent) = tokio::join!(
        publish,
        mpc.send_decryption_hash(listing_key, winner, transfer.clone())
    );

    if let Err(e) = &published {
        warn!("Failed to publish sealed content key for listing {listing_key}: {e}");
    }
    if let Err(e) = &sent {
        error!("Failed to send sealed content key to winner {winner}: {e}");
        // Let a later (re-sent) reveal retry the fast path.
        reset_verification(mpc, listing_key).await;
    }
    if published.is_ok() || sent.is_ok() {
        mpc.set_auction_phase(listing_key, AuctionPhase::Completed)
            .await;
    }
}

async fn reset_verification(mpc: &MpcOrchestrator, listing_key: &RecordKey) {
    if let Some(state) = mpc
        .pending_verifications()
        .lock()
        .await
        .get_mut(listing_key)
    {
        state.verified = None;
    }
}

/// Register every buffered SellerRegistration, if the master registry key is
/// known. Entries stay buffered otherwise.
async fn drain_pending_seller_registrations(
    registry_ops: &Mutex<RegistryOperations>,
    pending: &Mutex<Vec<(PublicKey, RecordKey, String)>>,
) {
    if registry_ops.lock().await.master_registry_key().is_none() {
        return;
    }
    let entries = std::mem::take(&mut *pending.lock().await);
    if entries.is_empty() {
        return;
    }
    debug!("Registering {} buffered SellerRegistrations", entries.len());
    for (seller_pubkey, catalog_key, signing_hex) in entries {
        let mut ops = registry_ops.lock().await;
        if let Err(e) = ops
            .register_seller(
                &seller_pubkey.to_string(),
                &catalog_key.to_string(),
                &signing_hex,
            )
            .await
        {
            warn!("Failed to register seller {}: {}", seller_pubkey, e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::{make_test_public_key, make_test_record_key, OfflineVeilid};
    use crate::veilid::bid_storage::BidStorage;
    use crate::veilid::dht::DHTOperations;
    use tokio_util::sync::CancellationToken;

    mod sealed_key {
        use super::*;
        use crate::marketplace::Listing;
        use crate::mocks::MockDht;
        use crate::veilid::identity::identity_public_key;
        use ed25519_dalek::SigningKey;
        use std::time::Duration;

        const POLL: Duration = Duration::from_millis(1);

        fn identity_coordinator(veilid: &OfflineVeilid) -> AuctionCoordinator {
            let sk = SigningKey::generate(&mut rand::thread_rng());
            AuctionCoordinator::new(
                veilid.api.clone(),
                DHTOperations::new(veilid.api.clone()),
                identity_public_key(&sk),
                sk,
                BidStorage::new(),
                0,
                "unit-test-network",
                CancellationToken::new(),
            )
        }

        /// A listing record owned by `seller` on a mock DHT.
        async fn mock_listing(
            dht: &MockDht,
            seller: &PublicKey,
        ) -> (<MockDht as DhtStore>::OwnedRecord, RecordKey) {
            let record = dht.create_record().await.unwrap();
            let key = MockDht::record_key(&record);
            let listing = Listing::builder()
                .key(key.clone())
                .seller(seller.clone())
                .title("sealed")
                .encrypted_content(vec![1], [0; 12], "c0ffee".into())
                .reserve_price(1)
                .auction_duration(60)
                .build()
                .unwrap();
            ListingOperations::new(dht.clone())
                .update_listing(&record, &listing)
                .await
                .unwrap();
            (record, key)
        }

        #[tokio::test]
        async fn winner_recovers_sealed_key_from_dht_and_others_cannot() {
            let veilid = OfflineVeilid::start().await;
            let seller = identity_coordinator(&veilid);
            let winner = identity_coordinator(&veilid);
            let loser = identity_coordinator(&veilid);
            let dht = MockDht::new();
            let (record, listing) = mock_listing(&dht, &seller.my_node_id).await;

            let transfer = seller
                .mpc
                .sealed_key_transfer(&listing, &winner.my_node_id, "c0ffee")
                .await
                .unwrap();
            dht.set_subkey(&record, subkeys::SEALED_CONTENT_KEY, transfer)
                .await
                .unwrap();

            assert!(winner
                .recover_sealed_key_from(&dht, &listing, Duration::ZERO, POLL * 2, POLL)
                .await
                .unwrap());
            assert_eq!(
                winner.get_decryption_key(&listing).await.as_deref(),
                Some("c0ffee")
            );
            assert!(!loser
                .recover_sealed_key_from(&dht, &listing, Duration::ZERO, POLL * 2, POLL)
                .await
                .unwrap());
            assert!(loser.get_decryption_key(&listing).await.is_none());
            drop((seller, winner, loser));
            veilid.shutdown().await;
        }

        #[tokio::test]
        async fn stored_transfer_not_signed_by_seller_is_rejected() {
            let veilid = OfflineVeilid::start().await;
            let seller = identity_coordinator(&veilid);
            let attacker = identity_coordinator(&veilid);
            let winner = identity_coordinator(&veilid);
            let dht = MockDht::new();
            let (record, listing) = mock_listing(&dht, &seller.my_node_id).await;

            // Correctly sealed to the winner, but signed by someone else.
            let forged = attacker
                .mpc
                .sealed_key_transfer(&listing, &winner.my_node_id, "bad")
                .await
                .unwrap();
            dht.set_subkey(&record, subkeys::SEALED_CONTENT_KEY, forged)
                .await
                .unwrap();

            assert!(!winner
                .recover_sealed_key_from(&dht, &listing, Duration::ZERO, POLL * 2, POLL)
                .await
                .unwrap());
            assert!(winner.get_decryption_key(&listing).await.is_none());
            drop((seller, attacker, winner));
            veilid.shutdown().await;
        }

        #[tokio::test]
        async fn recovery_gives_up_when_nothing_was_published() {
            let veilid = OfflineVeilid::start().await;
            let seller = identity_coordinator(&veilid);
            let winner = identity_coordinator(&veilid);
            let dht = MockDht::new();
            let (_, listing) = mock_listing(&dht, &seller.my_node_id).await;

            assert!(!winner
                .recover_sealed_key_from(&dht, &listing, Duration::ZERO, POLL * 3, POLL)
                .await
                .unwrap());
            drop((seller, winner));
            veilid.shutdown().await;
        }

        #[tokio::test]
        async fn recovery_wakes_on_the_sellers_later_publish() {
            use crate::mocks::dht::SharedDhtHandle;
            let veilid = OfflineVeilid::start().await;
            let seller = identity_coordinator(&veilid);
            let winner = Arc::new(identity_coordinator(&veilid));
            let shared = SharedDhtHandle::new();
            let seller_dht = shared.create_party_view(seller.my_node_id.clone());
            let winner_dht = shared.create_party_view(winner.my_node_id.clone());
            let (record, listing) = mock_listing(&seller_dht, &seller.my_node_id).await;

            // A safety-net poll far beyond the test's patience: only the
            // watch can wake the winner in time.
            let slow = Duration::from_mins(1);
            let waiting = {
                let (winner, listing) = (Arc::clone(&winner), listing.clone());
                tokio::spawn(async move {
                    winner
                        .recover_sealed_key_from(&winner_dht, &listing, POLL, slow, slow)
                        .await
                })
            };
            tokio::time::sleep(Duration::from_millis(50)).await;
            let transfer = seller
                .mpc
                .sealed_key_transfer(&listing, &winner.my_node_id, "c0ffee")
                .await
                .unwrap();
            seller_dht
                .set_subkey(&record, subkeys::SEALED_CONTENT_KEY, transfer)
                .await
                .unwrap();

            let recovered = tokio::time::timeout(Duration::from_secs(10), waiting)
                .await
                .expect("watch did not wake the winner")
                .unwrap()
                .unwrap();
            assert!(recovered);
            assert_eq!(
                winner.get_decryption_key(&listing).await.as_deref(),
                Some("c0ffee")
            );
            drop((seller, winner));
            veilid.shutdown().await;
        }

        #[tokio::test]
        async fn one_recovery_task_per_listing_and_it_stops_on_shutdown() {
            let veilid = OfflineVeilid::start().await;
            let winner = Arc::new(identity_coordinator(&veilid));
            let listing = make_test_record_key(5);

            winner.spawn_sealed_key_recovery(listing.clone());
            winner.spawn_sealed_key_recovery(listing.clone());
            assert_eq!(winner.key_recoveries.lock().len(), 1);

            winner.shutdown.cancel();
            tokio::time::timeout(Duration::from_secs(5), async {
                while !winner.key_recoveries.lock().is_empty() {
                    tokio::time::sleep(POLL).await;
                }
            })
            .await
            .expect("recovery task outlived shutdown");
            drop(winner);
            veilid.shutdown().await;
        }

        #[tokio::test]
        async fn fast_path_blob_opens_only_for_its_recipient() {
            let veilid = OfflineVeilid::start().await;
            let winner = identity_coordinator(&veilid);
            let other = identity_coordinator(&veilid);
            let listing = make_test_record_key(9);
            let sealed = key_delivery::seal_content_key(
                &veilid.api,
                &listing,
                &winner.my_node_id,
                b"c0ffee",
            )
            .await
            .unwrap();
            let sealed_hex = hex::encode(sealed);

            // A transfer re-addressed to another node does not open for it.
            other
                .accept_sealed_key(listing.clone(), other.my_node_id.clone(), &sealed_hex)
                .await
                .unwrap();
            assert!(other.get_decryption_key(&listing).await.is_none());

            // Malformed payloads are rejected without storing anything.
            winner
                .accept_sealed_key(listing.clone(), winner.my_node_id.clone(), "not hex")
                .await
                .unwrap();
            assert!(winner.get_decryption_key(&listing).await.is_none());

            winner
                .accept_sealed_key(listing.clone(), winner.my_node_id.clone(), &sealed_hex)
                .await
                .unwrap();
            assert_eq!(
                winner.get_decryption_key(&listing).await.as_deref(),
                Some("c0ffee")
            );
            drop((winner, other));
            veilid.shutdown().await;
        }
    }

    pub(in crate::veilid::auction_coordinator) fn offline_coordinator(
        veilid: &OfflineVeilid,
    ) -> AuctionCoordinator {
        AuctionCoordinator::new(
            veilid.api.clone(),
            DHTOperations::new(veilid.api.clone()),
            make_test_public_key(1),
            ed25519_dalek::SigningKey::generate(&mut rand::thread_rng()),
            BidStorage::new(),
            0,
            "unit-test-network",
            CancellationToken::new(),
        )
    }

    #[tokio::test]
    async fn seller_registration_buffered_after_drain_is_replayed() {
        let veilid = OfflineVeilid::start().await;
        let coord = offline_coordinator(&veilid);
        // Registration saw no key; meanwhile the announcement set the key and
        // drained the (still empty) buffer.  Our late push must not strand.
        let expected = coord
            .registry_ops
            .lock()
            .await
            .expected_master_registry_key();
        coord.handle_registry_announcement(expected).await.unwrap();
        let seller_sk = ed25519_dalek::SigningKey::generate(&mut rand::thread_rng());
        coord
            .handle_seller_registration(
                crate::veilid::identity::identity_public_key(&seller_sk),
                make_test_record_key(5),
                seller_sk.verifying_key().to_bytes(),
            )
            .await
            .unwrap();
        // The drain runs off the reply path; it must still empty the buffer.
        let drained = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !coord.pending_seller_registrations.lock().await.is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(drained.is_ok(), "buffered SellerRegistration was stranded");
        drop(coord);
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn mpc_signal_buffered_after_watch_drain_is_replayed() {
        let veilid = OfflineVeilid::start().await;
        let coord = offline_coordinator(&veilid);
        let listing = make_test_record_key(7);
        let party = make_test_public_key(8);
        // Handler saw no route manager; meanwhile watch_listing created it
        // and drained the buffer.  The late-buffered signal must be applied.
        coord.mpc.ensure_route_manager(&listing).await;
        coord
            .buffer_mpc_signal(
                listing.clone(),
                BufferedMpcSignal::Ready {
                    party_pubkey: party.clone(),
                    num_parties: 3,
                    timestamp: now_unix(),
                    received_at: now_unix(),
                },
            )
            .await;
        let manager = coord
            .mpc
            .route_managers()
            .lock()
            .await
            .get(&listing)
            .cloned();
        let ready = manager.unwrap().lock().await.ready_parties.clone();
        assert_eq!(ready.lock().await.get(&party).map(|e| e.0), Some(3));
        assert!(!coord
            .buffered_mpc_signals
            .lock()
            .await
            .contains_key(&listing));
        drop(coord);
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn mpc_ready_ack_reports_responders_own_count_once_in_barrier() {
        use crate::veilid::mpc_routes::parse_ready_ack;
        let veilid = OfflineVeilid::start().await;
        let coord = offline_coordinator(&veilid);
        let listing = make_test_record_key(3);
        coord.mpc.ensure_route_manager(&listing).await;

        // Not in the barrier yet: no readiness to report.
        assert!(coord.signed_mpc_ready_ack(&listing).await.is_none());

        // We entered the barrier expecting 4 parties.
        let manager = coord
            .mpc
            .route_managers()
            .lock()
            .await
            .get(&listing)
            .cloned()
            .unwrap();
        manager
            .lock()
            .await
            .register_ready(coord.my_node_id.clone(), 4, now_unix())
            .await;

        let ack = coord.signed_mpc_ready_ack(&listing).await.unwrap();
        let parsed = parse_ready_ack(
            &ack,
            &listing,
            &coord.my_node_id,
            Some(&coord.signing_pubkey_bytes()),
            now_unix(),
        );
        // Our own count (4), regardless of what the requester expected, so a
        // requester expecting 3 detects the divergence.
        let (count, _) = parsed.unwrap();
        assert_eq!(count, 4);
        drop(coord);
        veilid.shutdown().await;
    }

    /// F1(a): a SellerRegistration claiming someone else's pubkey must be
    /// rejected, or the first claimant squats the victim's registry slot and
    /// its signing key (enabling forged DecryptionHashTransfers).
    #[tokio::test]
    async fn seller_registration_signed_by_another_key_is_rejected() {
        use crate::veilid::identity::identity_public_key;
        let veilid = OfflineVeilid::start().await;
        let coord = offline_coordinator(&veilid);
        let victim_sk = ed25519_dalek::SigningKey::generate(&mut rand::thread_rng());
        let attacker_sk = ed25519_dalek::SigningKey::generate(&mut rand::thread_rng());
        let victim = identity_public_key(&victim_sk);

        // No master registry key yet, so accepted registrations are buffered.
        coord
            .handle_seller_registration(
                victim.clone(),
                make_test_record_key(66),
                attacker_sk.verifying_key().to_bytes(),
            )
            .await
            .unwrap();
        assert!(coord.pending_seller_registrations.lock().await.is_empty());

        coord
            .handle_seller_registration(
                victim.clone(),
                make_test_record_key(7),
                victim_sk.verifying_key().to_bytes(),
            )
            .await
            .unwrap();
        let pending = coord.pending_seller_registrations.lock().await.clone();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, victim);
        assert_eq!(pending[0].1, make_test_record_key(7));
        drop(coord);
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn registry_announcement_rejects_non_derived_key() {
        let veilid = OfflineVeilid::start().await;
        let coord = offline_coordinator(&veilid);

        coord
            .handle_registry_announcement(make_test_record_key(666))
            .await
            .unwrap();
        assert_eq!(coord.registry_ops.lock().await.master_registry_key(), None);

        let expected = coord
            .registry_ops
            .lock()
            .await
            .expected_master_registry_key();
        coord
            .handle_registry_announcement(expected.clone())
            .await
            .unwrap();
        assert_eq!(
            coord.registry_ops.lock().await.master_registry_key(),
            Some(expected)
        );
        drop(coord);
        veilid.shutdown().await;
    }
}
