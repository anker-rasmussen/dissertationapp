//! Signing key resolution helpers for auction message authentication.

use std::time::Duration;

use tracing::warn;
use veilid_core::{PublicKey, RecordKey};

use super::AuctionCoordinator;
use crate::error::MarketResult;
use crate::marketplace::BidRecord;

use super::super::bid_ops::BidOperations;
use super::super::dht::fetch_when_visible;
use super::super::identity::{identity_signer, signer_is_identity};
use super::super::listing_ops::ListingOperations;

/// How long a bid announcement waits for the announced BidRecord to become
/// readable (the bidder publishes it moments before announcing).
const BID_RECORD_VISIBILITY_TIMEOUT: Duration = Duration::from_secs(20);

impl AuctionCoordinator {
    /// Resolve the expected signing key for a listing's seller, if known.
    pub(super) async fn seller_signing_key_for_listing(
        &self,
        listing_key: &RecordKey,
    ) -> MarketResult<Option<[u8; 32]>> {
        let listing_ops = ListingOperations::new(self.dht.clone());
        let Some(listing) = listing_ops.get_listing(listing_key).await? else {
            return Ok(None);
        };

        // The seller's identity *is* its signing key.  A registry entry or a
        // bid record naming the seller is not proof: anyone can write one.
        Ok(identity_signer(&listing.seller))
    }

    /// Validate that a bid announcement message is signed by the bid owner.
    pub(super) async fn validate_bid_announcement_signer(
        &self,
        listing_key: &RecordKey,
        bidder: &PublicKey,
        bid_record_key: &RecordKey,
        signer: [u8; 32],
    ) -> MarketResult<bool> {
        // The bidder announces right after publishing, so its record may not
        // be readable here yet. Dropping the announcement then would leave the
        // bidder out of this node's party set for good (the sender only sees
        // the receipt ACK), so wait for the record instead.
        let bid_ops = BidOperations::new(self.dht.clone());
        let bid_record = match fetch_when_visible(
            &format!("Bid record {bid_record_key}"),
            BID_RECORD_VISIBILITY_TIMEOUT,
            || bid_ops.fetch_bid(bid_record_key),
        )
        .await
        {
            Ok(record) => record,
            Err(e) => {
                warn!("Rejecting bid announcement: bid record {bid_record_key} unreadable: {e}");
                return Ok(false);
            }
        };

        Ok(bid_announcement_binding_ok(
            &bid_record,
            listing_key,
            bidder,
            bid_record_key,
            signer,
        ))
    }
}

/// Check a fetched BidRecord against the announcement naming it.
///
/// The envelope `signer` must be the announced `bidder`'s own identity key:
/// a BidRecord is attacker-writable data, so its `signing_pubkey` alone does
/// not prove who the bidder is (a forged record naming a victim would
/// otherwise take the victim's party slot, since registries dedup by bidder).
pub(super) fn bid_announcement_binding_ok(
    bid_record: &BidRecord,
    listing_key: &RecordKey,
    bidder: &PublicKey,
    bid_record_key: &RecordKey,
    signer: [u8; 32],
) -> bool {
    if bid_record.listing_key != *listing_key {
        warn!(
            "Rejecting bid announcement: listing mismatch (msg {}, record {})",
            listing_key, bid_record.listing_key
        );
        return false;
    }

    if bid_record.bidder != *bidder {
        warn!(
            "Rejecting bid announcement: bidder mismatch (msg {}, record {})",
            bidder, bid_record.bidder
        );
        return false;
    }

    if bid_record.bid_key != *bid_record_key {
        warn!(
            "Rejecting bid announcement: bid key mismatch (msg {}, record {})",
            bid_record_key, bid_record.bid_key
        );
        return false;
    }

    if !signer_is_identity(bidder, &signer) {
        warn!("Rejecting bid announcement: signer is not bidder {bidder}'s identity key");
        return false;
    }

    if bid_record.signing_pubkey != signer {
        warn!("Rejecting bid announcement: signer mismatch");
        return false;
    }

    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::make_test_record_key;
    use crate::veilid::bid_announcement::BidAnnouncementRegistry;
    use crate::veilid::identity::identity_public_key;
    use ed25519_dalek::SigningKey;

    fn key() -> SigningKey {
        SigningKey::generate(&mut rand::thread_rng())
    }

    /// F1(b): a forged BidRecord naming the victim, announced before the
    /// victim's own, must not take the victim's party slot (the seller's
    /// bid registry dedups by bidder, so whatever is accepted first wins).
    #[test]
    fn forged_bid_record_cannot_take_victims_party_slot() {
        let (victim_sk, attacker_sk) = (key(), key());
        let victim = identity_public_key(&victim_sk);
        let victim_signer = victim_sk.verifying_key().to_bytes();
        let attacker_signer = attacker_sk.verifying_key().to_bytes();
        let listing = make_test_record_key(1);
        let (forged_key, genuine_key) = (make_test_record_key(66), make_test_record_key(7));
        let record = |bid_key: &RecordKey, signing_pubkey| BidRecord {
            listing_key: listing.clone(),
            bidder: victim.clone(),
            commitment: [1; 32],
            timestamp: 1000,
            bid_key: bid_key.clone(),
            signing_pubkey,
        };

        // Attacker-written record naming the victim but carrying (and signed
        // by) the attacker's key, announced first; then the genuine one.
        let arrivals = [
            (
                record(&forged_key, attacker_signer),
                &forged_key,
                attacker_signer,
            ),
            (
                record(&genuine_key, victim_signer),
                &genuine_key,
                victim_signer,
            ),
        ];
        let mut registry = BidAnnouncementRegistry::new();
        for (rec, bid_key, signer) in &arrivals {
            if bid_announcement_binding_ok(rec, &listing, &victim, bid_key, *signer) {
                registry.add(victim.clone(), (*bid_key).clone(), 1000);
            }
        }
        assert_eq!(registry.announcements.len(), 1);
        assert_eq!(registry.announcements[0].1, genuine_key);

        // Copying the victim's key into the forged record does not help: the
        // attacker still cannot sign as the victim.
        let copied = record(&forged_key, victim_signer);
        assert!(!bid_announcement_binding_ok(
            &copied,
            &listing,
            &victim,
            &forged_key,
            attacker_signer
        ));
    }
}
