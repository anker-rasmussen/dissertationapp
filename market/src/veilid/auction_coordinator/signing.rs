//! Signing key resolution helpers for auction message authentication.

use tracing::warn;
use veilid_core::{PublicKey, RecordKey};

use super::AuctionCoordinator;
use crate::config::subkeys;
use crate::error::MarketResult;
use crate::marketplace::BidRecord;

use super::super::bid_announcement::BidAnnouncementRegistry;
use super::super::bid_ops::BidOperations;
use super::super::identity::{identity_signer, signer_is_identity};
use super::super::listing_ops::ListingOperations;

impl AuctionCoordinator {
    /// Resolve the expected signing key for a bidder in this listing, if known.
    ///
    /// Checks DHT BID_ANNOUNCEMENTS first, then falls back to locally-received
    /// bid announcements. The local fallback is needed because DHT propagation
    /// can lag behind real-time delivery, causing signer verification to fail
    /// for parties whose bids are already known locally.
    pub(super) async fn expected_bidder_signing_key(
        &self,
        listing_key: &RecordKey,
        bidder: &PublicKey,
    ) -> MarketResult<Option<[u8; 32]>> {
        // Try DHT BID_ANNOUNCEMENTS first (authoritative).
        let bid_record_key = if let Some(registry_data) = self
            .dht
            .get_value_at_subkey(listing_key, subkeys::BID_ANNOUNCEMENTS, true)
            .await?
        {
            let registry = BidAnnouncementRegistry::from_bytes(&registry_data)?;
            registry
                .announcements
                .iter()
                .find(|(b, _, _)| b == bidder)
                .map(|(_, key, _)| key.clone())
        } else {
            None
        };

        // Fallback: check locally-received bid announcements.
        let bid_record_key = if let Some(k) = bid_record_key {
            k
        } else {
            let local = self.logic.get_bid_announcements(listing_key).await;
            let Some(k) = local
                .as_ref()
                .and_then(|l| l.iter().find(|(b, _)| b == bidder))
                .map(|(_, key)| key.clone())
            else {
                return Ok(None);
            };
            k
        };

        let bid_ops = BidOperations::new(self.dht.clone());
        let Some(bid_record) = bid_ops.fetch_bid(&bid_record_key).await? else {
            return Ok(None);
        };

        if bid_record.listing_key != *listing_key || bid_record.bidder != *bidder {
            warn!(
                "Bid record identity mismatch for bidder {} on listing {}",
                bidder, listing_key
            );
            return Ok(None);
        }

        if !bid_record.is_signer_bound() {
            warn!(
                "Bid record for bidder {} is not signed by the bidder's identity; rejecting",
                bidder
            );
            return Ok(None);
        }

        Ok(Some(bid_record.signing_pubkey))
    }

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
        let bid_ops = BidOperations::new(self.dht.clone());
        let Some(bid_record) = bid_ops.fetch_bid(bid_record_key).await? else {
            warn!(
                "Rejecting bid announcement: bid record {} not found",
                bid_record_key
            );
            return Ok(false);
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
