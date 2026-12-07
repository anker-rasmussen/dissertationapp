//! Auction message handlers for each `AuctionMessage` variant.

use std::sync::Arc;
use tracing::{debug, error, info, warn};
use veilid_core::{PublicKey, RecordKey, RouteBlob};

use super::{AuctionCoordinator, BufferedMpcSignal};
use crate::config::{now_unix, subkeys};
use crate::error::MarketResult;

use super::super::bid_announcement::BidAnnouncementRegistry;
use super::super::registry::RegistryOperations;
use tokio::sync::Mutex;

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

        // Delegate state management to AuctionLogic
        self.logic
            .process_decryption_transfer(listing_key.clone(), winner.clone(), decryption_hash)
            .await?;

        if winner == self.my_node_id {
            self.mpc.clear_expected_winner(&listing_key).await;
            self.mpc.cleanup_route_manager(&listing_key).await;
        }
        self.mpc
            .set_auction_phase(
                &listing_key,
                super::super::mpc_orchestrator::AuctionPhase::Completed,
            )
            .await;
        Ok(())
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
            // It is never published to the DHT (PublicListing omits it).
            match self.get_decryption_key(&listing_key).await {
                Some(dec_key) => {
                    // Detached: sending inline from the update dispatcher
                    // deadlocks with the winner (whose dispatcher is blocked
                    // awaiting this handler's app_call reply) until both RPC
                    // timeouts fire (~20s per auction).
                    let mpc = Arc::clone(&self.mpc);
                    let listing_key = listing_key.clone();
                    let winner = winner.clone();
                    tokio::spawn(async move {
                        if let Err(e) = mpc
                            .send_decryption_hash(&listing_key, &winner, &dec_key)
                            .await
                        {
                            error!("Failed to send decryption key to winner: {}", e);
                            // Let a later (re-sent) reveal retry delivery.
                            if let Some(state) = mpc
                                .pending_verifications()
                                .lock()
                                .await
                                .get_mut(&listing_key)
                            {
                                state.verified = None;
                            }
                        } else {
                            mpc.set_auction_phase(
                                &listing_key,
                                super::super::mpc_orchestrator::AuctionPhase::Completed,
                            )
                            .await;
                        }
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
