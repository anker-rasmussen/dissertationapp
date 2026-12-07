//! Market identity binding (see `docs/identity-binding.md`).
//!
//! A node's market identity (`bidder`, `seller`, `party_pubkey`, …) is its
//! Veilid node ID.  For VLD0 the node ID is the node's Ed25519 public key
//! itself, so the market generates that keypair, hands it to Veilid as the
//! node identity, and signs every `SignedEnvelope` with the same key.  The
//! binding check is then a byte comparison: a message is "from" identity
//! `X` only if its envelope signer *is* `X`.  Nothing has to be looked up
//! in, or trusted from, a registry or a DHT record written by someone else.

use ed25519_dalek::SigningKey;
use veilid_core::{
    BarePublicKey, BareSecretKey, PublicKey, PublicKeyGroup, SecretKey, SecretKeyGroup,
    CRYPTO_KIND_VLD0,
};

/// The VLD0 public key (= Veilid node ID) of a market signing key.
pub fn identity_public_key(signing_key: &SigningKey) -> PublicKey {
    PublicKey::new(
        CRYPTO_KIND_VLD0,
        BarePublicKey::new(&signing_key.verifying_key().to_bytes()),
    )
}

/// Veilid `routing_table.{public_keys, secret_keys}` that make `signing_key`
/// this node's VLD0 identity.
pub fn node_identity_keys(signing_key: &SigningKey) -> (PublicKeyGroup, SecretKeyGroup) {
    let mut public_keys = PublicKeyGroup::new();
    public_keys.add(identity_public_key(signing_key));
    let mut secret_keys = SecretKeyGroup::new();
    secret_keys.add(SecretKey::new(
        CRYPTO_KIND_VLD0,
        BareSecretKey::new(&signing_key.to_bytes()),
    ));
    (public_keys, secret_keys)
}

/// The Ed25519 verifying key bytes an identity signs with (VLD0 only).
///
/// Key validity is not checked here: it is checked when an envelope's
/// signature is verified, and a byte comparison against that signer suffices.
pub fn identity_signer(identity: &PublicKey) -> Option<[u8; 32]> {
    if identity.kind() != CRYPTO_KIND_VLD0 {
        return None;
    }
    let bytes: [u8; 32] = identity.ref_value().as_ref().try_into().ok()?;
    (bytes != [0u8; 32]).then_some(bytes)
}

/// True iff `signer` (an envelope's verifying key) is `identity`'s own key.
pub fn signer_is_identity(identity: &PublicKey, signer: &[u8; 32]) -> bool {
    identity_signer(identity).as_ref() == Some(signer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::make_test_public_key;

    #[test]
    fn identity_roundtrips_to_its_signing_key() {
        let sk = SigningKey::generate(&mut rand::thread_rng());
        let id = identity_public_key(&sk);
        let signer = sk.verifying_key().to_bytes();
        assert_eq!(identity_signer(&id), Some(signer));
        assert!(signer_is_identity(&id, &signer));

        let other = SigningKey::generate(&mut rand::thread_rng());
        assert!(!signer_is_identity(&id, &other.verifying_key().to_bytes()));
    }

    #[test]
    fn identity_string_form_parses_back() {
        // Node IDs reach the market as strings (`NodeState::node_ids`).
        let sk = SigningKey::generate(&mut rand::thread_rng());
        let id = identity_public_key(&sk);
        let parsed = PublicKey::try_from(id.to_string().as_str()).unwrap();
        assert_eq!(parsed, id);
    }

    #[test]
    fn signer_must_equal_identity_bytes() {
        let pk = make_test_public_key(9);
        assert!(!signer_is_identity(&pk, &[9u8; 32]));
    }

    /// Veilid must adopt the injected keypair as its node identity, and the
    /// resulting node ID must be the identity public key (VLD0 node IDs are
    /// the raw 32-byte public key).
    #[tokio::test]
    async fn veilid_adopts_injected_identity_as_node_id() {
        use std::sync::Arc;
        use veilid_core::{
            api_startup, VeilidConfig, VeilidConfigNetwork, VeilidConfigProtectedStore,
            VeilidConfigRoutingTable, VeilidConfigTableStore,
        };

        let sk = SigningKey::generate(&mut rand::thread_rng());
        let (public_keys, secret_keys) = node_identity_keys(&sk);
        let namespace = format!("market-identity-{}", std::process::id());
        let dir = std::env::temp_dir().join(&namespace);
        std::fs::create_dir_all(&dir).unwrap();
        let config = VeilidConfig {
            program_name: "market".into(),
            namespace,
            protected_store: VeilidConfigProtectedStore {
                always_use_insecure_storage: true,
                directory: dir.join("protected").to_string_lossy().into_owned(),
                ..Default::default()
            },
            table_store: VeilidConfigTableStore {
                directory: dir.join("table").to_string_lossy().into_owned(),
                ..Default::default()
            },
            network: VeilidConfigNetwork {
                routing_table: VeilidConfigRoutingTable {
                    public_keys,
                    secret_keys,
                    ..Default::default()
                },
                ..Default::default()
            },
            ..Default::default()
        };
        let api = api_startup(Arc::new(|_| {}), config).await.unwrap();
        // Unattached nodes report no network state, so read back the identity
        // the routing table persisted at startup.
        // Since 0.5.8 the table store is reached via open_table_db and values
        // are written as "CBOR"-prefixed CBOR (a 32-byte key never compresses,
        // so no "LZ4C" wrapper).
        let table = api.open_table_db("__veilid_config", 1).await.unwrap();
        let raw = table
            .load(0, (&b"public_key_VLD0"[..]).into())
            .await
            .unwrap();
        drop(table);
        let stored: Option<PublicKey> = raw.map(|raw| {
            let cbor = raw.strip_prefix(b"CBOR").expect("CBOR table value");
            ciborium::from_reader(cbor).unwrap()
        });
        api.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);

        assert_eq!(stored, Some(identity_public_key(&sk)));
    }
}
