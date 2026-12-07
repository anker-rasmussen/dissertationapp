//! Content-key delivery to the auction winner via Veilid HPKE.
//!
//! After the seller verifies the winner's bid reveal, it seals the listing's
//! content key to the winner's identity with the VLD0 crypto system's HPKE
//! (`encapsulation_key_from_signing_key` + `hpke_seal`).  The node identity
//! *is* the Ed25519 signing key (see `docs/identity-binding.md`), so no extra
//! key distribution is needed: the winner opens with its signing secret.
//!
//! The sealed blob travels inside a signed `DecryptionHashTransfer` on two
//! paths: an `app_call` over the winner's MPC route (fast path) and the
//! seller-owned listing subkey [`subkeys::SEALED_CONTENT_KEY`] (durable path
//! for winners that missed the call).  See `docs/key-delivery.md`.

use std::time::Duration;

use veilid_core::bytes::Bytes;
use veilid_core::{BareSecretKey, PublicKey, RecordKey, SecretKey, VeilidAPI, CRYPTO_KIND_VLD0};

use crate::config::subkeys;
use crate::error::{MarketError, MarketResult};
use crate::traits::DhtStore;

/// Domain-separation label bound into every seal's AAD.
pub const KEY_DELIVERY_LABEL: &[u8] = b"market/key-delivery/v1";

/// Default number of DHT reads the winner makes before giving up.
pub const SEALED_KEY_POLL_ATTEMPTS: u32 = 10;

/// Default delay between the winner's DHT reads.
pub const SEALED_KEY_POLL_INTERVAL: Duration = Duration::from_secs(3);

/// AAD binding a seal to one listing and one recipient.
///
/// `len(listing) || listing || len(winner) || winner || label`, with
/// big-endian `u32` lengths so no two (listing, winner) pairs collide.
pub fn key_delivery_aad(listing_key: &RecordKey, winner: &PublicKey) -> Vec<u8> {
    let listing = listing_key.to_string();
    let winner = winner.to_string();
    let mut aad = Vec::with_capacity(8 + listing.len() + winner.len() + KEY_DELIVERY_LABEL.len());
    for part in [listing.as_bytes(), winner.as_bytes()] {
        // Keys are short canonical strings; a 4 GiB key cannot exist.
        aad.extend_from_slice(&u32::try_from(part.len()).unwrap_or(u32::MAX).to_be_bytes());
        aad.extend_from_slice(part);
    }
    aad.extend_from_slice(KEY_DELIVERY_LABEL);
    aad
}

/// Seal `content_key` so only `winner` can open it, bound to `listing_key`.
pub async fn seal_content_key(
    api: &VeilidAPI,
    listing_key: &RecordKey,
    winner: &PublicKey,
    content_key: &[u8],
) -> MarketResult<Vec<u8>> {
    let crypto = api.crypto()?;
    let vld0 = crypto
        .get_async(CRYPTO_KIND_VLD0)
        .ok_or_else(|| MarketError::Crypto("VLD0 crypto system unavailable".into()))?;
    let recipient = vld0.encapsulation_key_from_signing_key(winner).await?;
    let sealed = vld0
        .hpke_seal(
            &recipient,
            Bytes::from(key_delivery_aad(listing_key, winner)),
            Bytes::copy_from_slice(content_key),
        )
        .await?;
    Ok(sealed.to_vec())
}

/// Open a sealed content key as `me`, holder of `signing_key`.
///
/// Fails if the blob was sealed to another identity or for another
/// (listing, recipient) pair.
pub async fn open_content_key(
    api: &VeilidAPI,
    listing_key: &RecordKey,
    me: &PublicKey,
    signing_key: &ed25519_dalek::SigningKey,
    sealed: &[u8],
) -> MarketResult<Vec<u8>> {
    let crypto = api.crypto()?;
    let vld0 = crypto
        .get_async(CRYPTO_KIND_VLD0)
        .ok_or_else(|| MarketError::Crypto("VLD0 crypto system unavailable".into()))?;
    let secret = SecretKey::new(
        CRYPTO_KIND_VLD0,
        BareSecretKey::new(&signing_key.to_bytes()),
    );
    let decap = vld0.decapsulation_key_from_signing_secret(&secret).await?;
    let opened = vld0
        .hpke_open(
            &decap,
            Bytes::from(key_delivery_aad(listing_key, me)),
            Bytes::copy_from_slice(sealed),
        )
        .await
        .map_err(|e| MarketError::Crypto(format!("sealed content key did not open: {e}")))?;
    Ok(opened.to_vec())
}

/// Read the listing's sealed-key subkey, polling up to `attempts` times.
///
/// Returns the stored (signed) transfer once present, `None` if it never
/// appeared or `done` reported (before a read) that it is no longer needed,
/// e.g. because the app_call fast path delivered the key meanwhile.  Read
/// errors count as misses: the record may not have propagated yet.
pub async fn poll_sealed_transfer<D, F, Fut>(
    dht: &D,
    listing_key: &RecordKey,
    attempts: u32,
    interval: Duration,
    done: F,
) -> Option<Vec<u8>>
where
    D: DhtStore,
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for attempt in 1..=attempts {
        if done().await {
            return None;
        }
        match dht
            .get_subkey(listing_key, subkeys::SEALED_CONTENT_KEY)
            .await
        {
            Ok(Some(value)) => return Some(value),
            Ok(None) => {}
            Err(e) => tracing::debug!("sealed key read {attempt}/{attempts} failed: {e}"),
        }
        if attempt < attempts {
            tokio::time::sleep(interval).await;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::{make_test_record_key, MockDht, OfflineVeilid};
    use crate::veilid::identity::identity_public_key;
    use ed25519_dalek::SigningKey;

    fn identity() -> (SigningKey, PublicKey) {
        let sk = SigningKey::generate(&mut rand::thread_rng());
        let pk = identity_public_key(&sk);
        (sk, pk)
    }

    #[test]
    fn aad_is_injective_and_labelled() {
        let (_, a) = identity();
        let (_, b) = identity();
        let (l1, l2) = (make_test_record_key(1), make_test_record_key(2));
        let aad = key_delivery_aad(&l1, &a);
        assert!(aad.ends_with(KEY_DELIVERY_LABEL));
        assert_eq!(aad, key_delivery_aad(&l1, &a));
        assert_ne!(aad, key_delivery_aad(&l2, &a));
        assert_ne!(aad, key_delivery_aad(&l1, &b));
    }

    #[tokio::test]
    async fn seal_open_roundtrip_with_veilid_crypto() {
        let veilid = OfflineVeilid::start().await;
        let (winner_sk, winner) = identity();
        let listing = make_test_record_key(7);
        let content_key = b"0123456789abcdef0123456789abcdef";

        let sealed = seal_content_key(&veilid.api, &listing, &winner, content_key)
            .await
            .unwrap();
        assert!(!sealed.windows(content_key.len()).any(|w| w == content_key));
        let opened = open_content_key(&veilid.api, &listing, &winner, &winner_sk, &sealed)
            .await
            .unwrap();
        assert_eq!(opened, content_key);
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn non_winner_cannot_open() {
        let veilid = OfflineVeilid::start().await;
        let (_, winner) = identity();
        let (other_sk, other) = identity();
        let listing = make_test_record_key(7);
        let sealed = seal_content_key(&veilid.api, &listing, &winner, b"secret")
            .await
            .unwrap();

        // Another identity, whether claiming its own or the winner's name.
        for claimed in [&other, &winner] {
            assert!(
                open_content_key(&veilid.api, &listing, claimed, &other_sk, &sealed)
                    .await
                    .is_err(),
                "non-winner opened the content key"
            );
        }
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn seal_for_another_listing_does_not_open() {
        let veilid = OfflineVeilid::start().await;
        let (winner_sk, winner) = identity();
        let sealed = seal_content_key(&veilid.api, &make_test_record_key(1), &winner, b"k")
            .await
            .unwrap();
        // Replaying listing 1's blob as listing 2's must fail the AAD check.
        assert!(open_content_key(
            &veilid.api,
            &make_test_record_key(2),
            &winner,
            &winner_sk,
            &sealed
        )
        .await
        .is_err());
        // Tampering is detected too.
        let mut tampered = sealed.clone();
        if let Some(last) = tampered.last_mut() {
            *last ^= 1;
        }
        assert!(open_content_key(
            &veilid.api,
            &make_test_record_key(1),
            &winner,
            &winner_sk,
            &tampered
        )
        .await
        .is_err());
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn poll_finds_transfer_published_late() {
        let seller = MockDht::new();
        let record = seller.create_record().await.unwrap();
        let listing = MockDht::record_key(&record);
        let winner_view = seller.clone();

        let reader = tokio::spawn(async move {
            poll_sealed_transfer(
                &winner_view,
                &listing,
                20,
                Duration::from_millis(10),
                || async { false },
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        seller
            .set_subkey(&record, subkeys::SEALED_CONTENT_KEY, b"sealed".to_vec())
            .await
            .unwrap();
        assert_eq!(reader.await.unwrap(), Some(b"sealed".to_vec()));
    }

    #[tokio::test]
    async fn poll_gives_up_after_bounded_attempts() {
        let dht = MockDht::new();
        let record = dht.create_record().await.unwrap();
        let listing = MockDht::record_key(&record);
        let reads = std::sync::atomic::AtomicU32::new(0);
        let polled = poll_sealed_transfer(&dht, &listing, 3, Duration::from_millis(1), || async {
            reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            false
        })
        .await;
        assert_eq!(polled, None);
        assert_eq!(reads.into_inner(), 3);
    }

    #[tokio::test]
    async fn poll_stops_once_key_arrived_elsewhere() {
        let dht = MockDht::new();
        let record = dht.create_record().await.unwrap();
        dht.set_subkey(&record, subkeys::SEALED_CONTENT_KEY, b"sealed".to_vec())
            .await
            .unwrap();
        let listing = MockDht::record_key(&record);
        let polled = poll_sealed_transfer(&dht, &listing, 3, Duration::from_millis(1), || async {
            true
        })
        .await;
        assert_eq!(polled, None);
    }
}
