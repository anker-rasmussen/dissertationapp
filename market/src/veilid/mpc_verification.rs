//! Post-MPC verification: bid commitment checks and winner communication.

use sha2::{Digest, Sha256};
use tracing::{debug, error, info, warn};
use veilid_core::{PublicKey, RecordKey};

use super::bid_announcement::AuctionMessage;
use super::key_delivery;
use super::listing_ops::ListingOperations;
use super::mpc_execution::MpcResultContract;
use super::mpc_orchestrator::{AuctionPhase, MpcOrchestrator};
use crate::config::now_unix;
use crate::error::{MarketError, MarketResult};
use crate::marketplace::BidIndex;

/// Verify a bid commitment against the revealed bid value and nonce.
///
/// Computes `SHA256(bid_value_le_bytes || nonce)` and compares with the stored commitment.
/// This is the core commitment verification used in the Danish Sugar Beet auction protocol.
pub fn verify_commitment(bid_value: u64, nonce: &[u8; 32], stored_commitment: &[u8; 32]) -> bool {
    use subtle::ConstantTimeEq;

    let mut hasher = Sha256::new();
    hasher.update(bid_value.to_le_bytes());
    hasher.update(nonce);
    let computed: [u8; 32] = hasher.finalize().into();
    computed.ct_eq(stored_commitment).into()
}

/// Named struct replacing the tuple `(PublicKey, u64, Option<bool>)` for pending verifications.
#[derive(Debug, Clone)]
pub(crate) struct VerificationState {
    pub winner_pubkey: PublicKey,
    pub mpc_winning_bid: u64,
    /// The winner's commitment as it was consumed by the MPC (BidIndex snapshot).
    /// The reveal must match the commitment that was fixed *before* the MPC ran;
    /// refetching from the DHT at verification time would let a bidder rewrite
    /// their record post-MPC and would fail spuriously when the fetch misses.
    pub winner_commitment: Option<[u8; 32]>,
    pub verified: Option<bool>,
}

impl VerificationState {
    /// Record the outcome of verifying a `WinnerBidReveal`.
    ///
    /// Returns `true` only for the first successful verification, i.e. when
    /// the caller should deliver the decryption key.  Duplicate reveals
    /// (redelivered AppCalls, the winner answering repeated challenges) are
    /// no-ops once verified, so the key is not re-sent after the route
    /// manager was already cleaned up, and a later bad reveal cannot
    /// overwrite an earlier success.
    pub fn record_verification(&mut self, verified: bool) -> bool {
        if self.verified == Some(true) {
            return false;
        }
        self.verified = Some(verified);
        verified
    }
}

impl MpcOrchestrator {
    /// Handle seller (party 0) MPC result: parse output, store verification, send challenge.
    pub(crate) async fn handle_seller_mpc_result(
        &self,
        result: &MpcResultContract,
        listing_key: &RecordKey,
        all_parties: &[PublicKey],
        bid_index: &BidIndex,
    ) {
        let (Some(winner_pid), Some(bid)) = (result.winner_party_id, result.winning_bid) else {
            warn!("Invalid seller MPC result contract: missing winner_party_id or winning_bid");
            return;
        };

        if winner_pid == 0 {
            // Winner is the seller (reserve price was highest) = no sale
            info!("No bidder exceeded the reserve price - no sale");
            self.cleanup_route_manager(listing_key).await;
        } else if winner_pid < all_parties.len() {
            let winner_pubkey = all_parties[winner_pid].clone();
            let key = listing_key.clone();

            let winner_commitment = bid_index
                .bids
                .iter()
                .find(|b| b.bidder == winner_pubkey)
                .map(|b| b.commitment);
            if winner_commitment.is_none() {
                warn!(
                    "MPC winner {} has no bid in the MPC-input BidIndex; verification will fail",
                    winner_pubkey
                );
            }

            // Store pending verification entry
            self.pending_verifications.lock().await.insert(
                key,
                VerificationState {
                    winner_pubkey: winner_pubkey.clone(),
                    mpc_winning_bid: bid,
                    winner_commitment,
                    verified: None,
                },
            );
            debug!("Stored pending verification for winner {}", winner_pubkey);

            // Send WinnerDecryptionRequest to winner via their MPC route (challenge)
            info!(
                "Sending challenge (WinnerDecryptionRequest) to winner {}",
                winner_pubkey
            );
            if let Err(e) = self
                .send_winner_challenge(listing_key, &winner_pubkey)
                .await
            {
                error!("Failed to send winner challenge: {}", e);
            }
        } else {
            error!(
                "Winner party ID {} out of range (only {} parties)",
                winner_pid,
                all_parties.len()
            );
        }
    }

    /// Handle bidder (party 1..N) MPC result: parse output, cleanup if lost.
    pub(crate) async fn handle_bidder_mpc_result(
        &self,
        result: &MpcResultContract,
        listing_key: &RecordKey,
    ) {
        let i_won = result.i_won.unwrap_or(false);

        if i_won {
            if self.mark_expected_winner(listing_key).await {
                info!("I won - answering seller challenge that arrived before our MPC result");
                if let Err(e) = self.send_bid_reveal_to_seller(listing_key).await {
                    error!("Failed responding to buffered challenge for {listing_key}: {e}");
                }
            } else {
                info!("I won - waiting for seller's challenge (WinnerDecryptionRequest)");
            }
        } else {
            info!("I lost - cleaning up route manager");
            self.clear_expected_winner(listing_key).await;
            self.cleanup_route_manager(listing_key).await;
            self.set_auction_phase(listing_key, AuctionPhase::Completed)
                .await;
        }
    }

    /// Verify winner's revealed bid against stored commitment (Danish Sugar Beet style).
    ///
    /// The commitment is the BidIndex snapshot captured when the MPC ran — the
    /// reveal must open the commitment that was fixed before the computation,
    /// so no DHT fetch belongs in this path (see [`VerificationState`]).
    /// Early returns are not a remote timing side-channel: Veilid `app_call`
    /// round-trip variance (~50-2000ms) dominates local verification time (~µs).
    pub async fn verify_winner_reveal(
        &self,
        listing_key: &RecordKey,
        winner: &PublicKey,
        bid_value: u64,
        nonce: &[u8; 32],
    ) -> bool {
        // 1. Get pending verification: expected winner, bid, and commitment snapshot
        let (expected_bid, expected_commitment) = {
            let verifications = self.pending_verifications.lock().await;
            if let Some(state) = verifications.get(listing_key) {
                if &state.winner_pubkey != winner {
                    warn!(
                        "Winner mismatch: expected {}, got {}",
                        state.winner_pubkey, winner
                    );
                    return false;
                }
                (state.mpc_winning_bid, state.winner_commitment)
            } else {
                warn!("No pending verification found for listing {}", listing_key);
                return false;
            }
        };

        // 2. Check bid value matches MPC output (store result, don't return early)
        let bid_matches = bid_value == expected_bid;

        // 3. Verify commitment: SHA256(bid_value || nonce) == MPC-input snapshot
        // Always perform this step regardless of bid_matches to prevent timing leaks
        let commitment_valid = expected_commitment
            .as_ref()
            .is_some_and(|commitment| verify_commitment(bid_value, nonce, commitment));

        // 4. Combine results and return
        let result = bid_matches && commitment_valid;

        if result {
            info!("Commitment verified for winner {}", winner);
        } else {
            warn!(
                "Verification failed for winner {} (bid_matches={}, commitment_present={})",
                winner,
                bid_matches,
                expected_commitment.is_some()
            );
        }

        result
    }

    /// Answer the seller's challenge: send our `WinnerBidReveal` (bid value +
    /// commitment nonce) to the seller via their MPC route.
    pub(crate) async fn send_bid_reveal_to_seller(
        &self,
        listing_key: &RecordKey,
    ) -> MarketResult<()> {
        let Some((bid_value, nonce)) = self.bid_storage.get_bid(listing_key).await else {
            let has_bid_key = self.bid_storage.get_bid_key(listing_key).await.is_some();
            return Err(MarketError::NotFound(format!(
                "local bid value/nonce missing for {listing_key} (bid key present: {has_bid_key})"
            )));
        };

        let listing_ops = ListingOperations::new(self.dht.clone());
        let seller_pubkey = match listing_ops.get_listing(listing_key).await {
            Ok(Some(listing)) => {
                debug!("Resolved seller pubkey from listing for {listing_key}");
                listing.seller
            }
            Ok(None) => {
                return Err(MarketError::NotFound(format!(
                    "Listing missing while sending reveal for {listing_key}"
                )));
            }
            Err(e) => {
                return Err(MarketError::Network(format!(
                    "Failed to resolve listing for reveal on {listing_key}: {e}"
                )));
            }
        };

        let message = AuctionMessage::winner_bid_reveal(
            listing_key.clone(),
            self.my_node_id.clone(),
            bid_value,
            nonce,
            now_unix(),
        );
        let data = message.to_signed_bytes(&self.signing_key)?;

        self.send_via_mpc_route(
            listing_key,
            &seller_pubkey,
            data,
            std::time::Duration::from_secs(crate::config::WINNER_REVEAL_TIMEOUT_SECS),
            "WinnerBidReveal",
        )
        .await
    }

    /// Send WinnerDecryptionRequest challenge to winner via their MPC route.
    pub async fn send_winner_challenge(
        &self,
        listing_key: &RecordKey,
        winner: &PublicKey,
    ) -> MarketResult<()> {
        let message = AuctionMessage::winner_decryption_request(
            listing_key.clone(),
            winner.clone(),
            now_unix(),
        );

        let data = message.to_signed_bytes(&self.signing_key)?;

        self.send_via_mpc_route(
            listing_key,
            winner,
            data,
            std::time::Duration::from_secs(crate::config::WINNER_REVEAL_TIMEOUT_SECS),
            "WinnerDecryptionRequest",
        )
        .await
    }

    /// Build the signed `DecryptionHashTransfer` for a verified winner.
    ///
    /// The content key is HPKE-sealed to the winner's identity (see
    /// [`key_delivery`]) and carried hex-encoded in `decryption_hash`; the
    /// same signed bytes go out over the app_call fast path and into the
    /// listing's sealed-key subkey.
    pub(crate) async fn sealed_key_transfer(
        &self,
        listing_key: &RecordKey,
        winner: &PublicKey,
        content_key: &str,
    ) -> MarketResult<Vec<u8>> {
        let sealed =
            key_delivery::seal_content_key(&self.api, listing_key, winner, content_key.as_bytes())
                .await?;
        AuctionMessage::decryption_hash_transfer(
            listing_key.clone(),
            winner.clone(),
            hex::encode(sealed),
            now_unix(),
        )
        .to_signed_bytes(&self.signing_key)
    }

    /// Send a signed sealed-key transfer (from [`Self::sealed_key_transfer`])
    /// to the auction winner via their MPC route.
    ///
    /// Uses the same retry loop as `send_winner_challenge` since if the route
    /// dies between challenge and key delivery the winner would prove they
    /// won but never receive the decryption key.
    pub async fn send_decryption_hash(
        &self,
        listing_key: &RecordKey,
        winner: &PublicKey,
        signed_transfer: Vec<u8>,
    ) -> MarketResult<()> {
        info!(
            "Sending sealed content key to winner {} for listing {}",
            winner, listing_key
        );

        self.send_via_mpc_route(
            listing_key,
            winner,
            signed_transfer,
            std::time::Duration::from_secs(crate::config::WINNER_REVEAL_TIMEOUT_SECS),
            "DecryptionHashTransfer",
        )
        .await?;

        self.cleanup_route_manager(listing_key).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_commitment(bid_value: u64, nonce: &[u8; 32]) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(bid_value.to_le_bytes());
        hasher.update(nonce);
        hasher.finalize().into()
    }

    fn pending_state() -> VerificationState {
        VerificationState {
            winner_pubkey: crate::mocks::make_test_public_key(3),
            mpc_winning_bid: 100,
            winner_commitment: None,
            verified: None,
        }
    }

    #[test]
    fn record_verification_delivers_key_only_once() {
        let mut state = pending_state();
        assert!(state.record_verification(true));
        // Duplicate reveal: already verified, do not send the key again.
        assert!(!state.record_verification(true));
        // A later bad reveal cannot revoke the success.
        assert!(!state.record_verification(false));
        assert_eq!(state.verified, Some(true));
    }

    #[test]
    fn record_verification_failure_then_success() {
        let mut state = pending_state();
        assert!(!state.record_verification(false));
        assert_eq!(state.verified, Some(false));
        assert!(state.record_verification(true));
    }

    #[test]
    fn test_verify_commitment_valid() {
        let nonce = [42u8; 32];
        let bid_value = 100u64;
        let commitment = make_commitment(bid_value, &nonce);
        assert!(verify_commitment(bid_value, &nonce, &commitment));
    }

    #[test]
    fn test_verify_commitment_wrong_bid_value() {
        let nonce = [42u8; 32];
        let commitment = make_commitment(100, &nonce);
        assert!(!verify_commitment(200, &nonce, &commitment));
    }

    #[test]
    fn test_verify_commitment_wrong_nonce() {
        let nonce = [42u8; 32];
        let wrong_nonce = [99u8; 32];
        let commitment = make_commitment(100, &nonce);
        assert!(!verify_commitment(100, &wrong_nonce, &commitment));
    }

    #[test]
    fn test_verify_commitment_zero_bid() {
        let nonce = [1u8; 32];
        let commitment = make_commitment(0, &nonce);
        assert!(verify_commitment(0, &nonce, &commitment));
    }

    #[test]
    fn test_verify_commitment_max_bid() {
        let nonce = [255u8; 32];
        let commitment = make_commitment(u64::MAX, &nonce);
        assert!(verify_commitment(u64::MAX, &nonce, &commitment));
    }

    #[test]
    fn test_commitment_deterministic() {
        let nonce = [7u8; 32];
        let bid_value = 500u64;
        let commitment1 = make_commitment(bid_value, &nonce);
        let commitment2 = make_commitment(bid_value, &nonce);
        assert_eq!(commitment1, commitment2);
        assert!(verify_commitment(bid_value, &nonce, &commitment1));
        assert!(verify_commitment(bid_value, &nonce, &commitment2));
    }
}
