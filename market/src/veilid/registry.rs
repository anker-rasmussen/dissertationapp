use sha2::{Digest, Sha256};
use tracing::{debug, info, warn};
use veilid_core::{
    BareKeyPair, BareOpaqueRecordKey, BarePublicKey, BareRecordKey, BareSecretKey, DHTSchema,
    KeyPair, RecordKey, VeilidAPIError, CRYPTO_KIND_VLD0,
};

use super::dht::{lease_record, DHTOperations, OwnedDHTRecord};
use super::registry_types::{
    CatalogEntry, MarketRegistry, RegistryEntry, RouteEntry, SellerCatalog, SellerEntry,
};
use crate::config::now_unix;
use crate::error::{MarketError, MarketResult};

/// How long `ensure_master_registry` waits for the network to come online
/// (open returns TryAgain) before giving up instead of creating the record.
const MASTER_REGISTRY_OPEN_OFFLINE_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// Bound on compare-and-merge retries when flushing the shared master registry.
const REGISTRY_FLUSH_MAX_ATTEMPTS: u32 = 5;

/// Derive a deterministic VLD0 keypair from the network key.
///
/// All nodes on the same network derive the same keypair, enabling any node
/// to create or write to the shared master registry DHT record.
fn derive_registry_keypair(network_key: &str) -> KeyPair {
    let mut hasher = Sha256::new();
    hasher.update(b"smpc-auction-market-registry:");
    hasher.update(network_key.as_bytes());
    let seed: [u8; 32] = hasher.finalize().into();

    let signing_key = ed25519_dalek::SigningKey::from_bytes(&seed);
    let verifying_key = signing_key.verifying_key();

    let bare_pub = BarePublicKey::new(&verifying_key.to_bytes());
    let bare_sec = BareSecretKey::new(&signing_key.to_bytes());
    KeyPair::new(CRYPTO_KIND_VLD0, BareKeyPair::new(bare_pub, bare_sec))
}

// ── Operations ───────────────────────────────────────────────────────

/// Shared-keypair registry operations.
///
/// All nodes derive the same keypair from the network key, so any node can
/// create or write to the master registry DHT record.
///
/// - **Any node**: can create-or-open the master registry, register sellers.
/// - **Seller node**: owns its own catalog DHT record, adds listings.
/// - **All nodes**: can read the master registry + seller catalogs for discovery.
pub struct RegistryOperations {
    dht: DHTOperations,
    /// Shared keypair derived from the network key (all nodes have the same one).
    shared_keypair: KeyPair,
    /// The master registry DHT key (set after create-or-open).
    master_registry_key: Option<RecordKey>,
    /// This seller's catalog DHT record (sellers only).
    seller_catalog_record: Option<OwnedDHTRecord>,
    /// Local G-Set replica rebuilt from DHT on startup; gossip fills gaps.
    local_registry: MarketRegistry,
}

impl RegistryOperations {
    pub fn new(dht: DHTOperations, network_key: &str) -> Self {
        Self {
            dht,
            shared_keypair: derive_registry_keypair(network_key),
            master_registry_key: None,
            seller_catalog_record: None,
            local_registry: MarketRegistry::default(),
        }
    }

    // ── Master registry (any node) ─────────────────────────────────

    /// Compute the deterministic record key for the master registry.
    ///
    /// Replicates Veilid's internal key derivation:
    /// `BLAKE3(VLD0_bytes || owner_pubkey || schema_compiled)`.
    /// Since the shared keypair is deterministic (derived from the network key),
    /// all nodes on the same network compute the same record key.
    fn compute_master_registry_key(&self) -> RecordKey {
        let owner_key: &[u8] = &self.shared_keypair.value().key();
        // DHTSchema::dflt(1).compile() = FourCC "DFLT" + 1u16 little-endian
        let schema_data: [u8; 6] = [b'D', b'F', b'L', b'T', 1, 0];

        let mut hash_input = Vec::with_capacity(4 + owner_key.len() + schema_data.len());
        hash_input.extend_from_slice(b"VLD0");
        hash_input.extend_from_slice(owner_key);
        hash_input.extend_from_slice(&schema_data);

        let hash = blake3::hash(&hash_input);
        let opaque = BareOpaqueRecordKey::new(hash.as_bytes());
        RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::new(opaque, None))
    }

    /// Create the master registry DHT record using the shared keypair.
    ///
    /// The first node to call this creates the record. The shared keypair
    /// means any node that knows the record key can write to it.
    ///
    /// `create_dht_record` unconditionally generates a **random** per-record
    /// encryption key.  Since the master registry must be readable by every
    /// node on the network (each of which would independently generate a
    /// *different* key), we immediately close the encrypted handle and
    /// re-open the record **without** an encryption key so that values are
    /// stored in plaintext on the DHT.
    pub async fn create_master_registry(&mut self) -> MarketResult<RecordKey> {
        let routing_context = self.dht.routing_context()?;
        let schema = DHTSchema::dflt(1)
            .map_err(|e| MarketError::Dht(format!("Failed to create DHT schema: {e}")))?;

        // Step 1: allocate the record (generates a random encryption key).
        let descriptor = routing_context
            .create_dht_record(CRYPTO_KIND_VLD0, schema, Some(self.shared_keypair.clone()))
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to create master registry: {e}")))?;

        // Step 2: close the encrypted handle.
        routing_context
            .close_dht_record(descriptor.key())
            .await
            .map_err(|e| {
                MarketError::Dht(format!("Failed to close encrypted registry handle: {e}"))
            })?;

        // Step 3: re-open with the deterministic key (no encryption key).
        let key = self.compute_master_registry_key();
        let _lease = lease_record(&key).await;
        let _ = routing_context
            .open_dht_record(key.clone(), Some(self.shared_keypair.clone()), None)
            .await
            .map_err(|e| {
                MarketError::Dht(format!(
                    "Failed to re-open master registry without encryption: {e}"
                ))
            })?;

        // Step 4: write initial data in plaintext.
        let empty = MarketRegistry::default();
        let data = empty.to_cbor().map_err(|e| {
            MarketError::Serialization(format!("Failed to serialize empty registry: {e}"))
        })?;
        let write_result = routing_context
            .set_dht_value(key.clone(), 0, data, None)
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to set initial registry value: {e}")));

        // Step 5: close the plaintext handle (always, even on error).
        routing_context.close_dht_record(key.clone()).await.ok();

        write_result?;

        info!("Created master registry at: {}", key);
        self.master_registry_key = Some(key.clone());
        Ok(key)
    }

    /// Ensure the master registry is available.
    ///
    /// 1. If the key is already known (from a peer broadcast or prior call), returns it.
    /// 2. Otherwise, computes the deterministic key and tries to open it
    ///    (handles restart / DHT-replication scenarios).
    /// 3. Falls back to creating a new record if it doesn't exist locally yet.
    pub async fn ensure_master_registry(&mut self) -> MarketResult<RecordKey> {
        if let Some(key) = &self.master_registry_key {
            return Ok(key.clone());
        }

        // Compute the deterministic key and try to open the existing record.
        // This handles two cases:
        //   a) Record exists from a previous app session (same node restart)
        //   b) Record was replicated here from another node that created it
        let expected_key = self.compute_master_registry_key();
        let routing_context = self.dht.routing_context()?;

        let lease = lease_record(&expected_key).await;
        let started = std::time::Instant::now();
        loop {
            let open_result = routing_context
                .open_dht_record(
                    expected_key.clone(),
                    Some(self.shared_keypair.clone()),
                    None,
                )
                .await;
            match open_result {
                Ok(_) => {
                    info!("Opened existing master registry at: {}", expected_key);
                    self.master_registry_key = Some(expected_key.clone());

                    // Seed local replica from DHT
                    if let Ok(Some(v)) = routing_context
                        .get_dht_value(expected_key.clone(), 0, true)
                        .await
                    {
                        if !v.data().is_empty() {
                            if let Ok(remote) = MarketRegistry::from_cbor(v.data()) {
                                self.local_registry.merge(&remote);
                                info!(
                                    sellers = self.local_registry.sellers.len(),
                                    "Seeded local replica from DHT"
                                );
                            }
                        }
                    }

                    routing_context
                        .close_dht_record(expected_key.clone())
                        .await
                        .ok();
                    return Ok(expected_key);
                }
                // Only a definite "no such record on the network" may create it.
                // Before PublicInternet is ready the open fails with TryAgain
                // ("offline"); creating then writes an empty seq-0 registry
                // offline, and that node never converged with everyone else's
                // registry: it saw no peers' routes and no peer saw its route, so
                // it missed every announcement (bench: place_bid KeyNotFound,
                // excluded bidders, key_delivery failures on cold devnets).
                Err(VeilidAPIError::TryAgain { message })
                    if started.elapsed() < MASTER_REGISTRY_OPEN_OFFLINE_WAIT =>
                {
                    debug!("Master registry open deferred (network not ready): {message}");
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
                Err(VeilidAPIError::KeyNotFound { .. }) => {
                    debug!("Master registry not found on the network, will create");
                    break;
                }
                Err(e) => {
                    return Err(MarketError::Dht(format!(
                        "Failed to open master registry {expected_key}: {e}"
                    )));
                }
            }
        }
        // create_master_registry takes the same lease
        drop(lease);

        self.create_master_registry().await
    }

    /// The only master registry key valid on this network (derived from the
    /// network key, see [`Self::compute_master_registry_key`]).
    pub fn expected_master_registry_key(&self) -> RecordKey {
        self.compute_master_registry_key()
    }

    /// Set the master registry key (received from a peer broadcast).
    ///
    /// The key is fully determined by the network key, so a peer-supplied key
    /// is accepted only if it equals the locally derived one.  Anything else
    /// would let the first peer to broadcast redirect this node's seller
    /// registry (and the signing-key lookups built on it) to a record it
    /// controls.  Returns `true` if the key was accepted.
    pub fn set_master_registry_key(&mut self, key: RecordKey) -> bool {
        let expected = self.compute_master_registry_key();
        if key != expected {
            warn!(
                "Rejecting master registry key {} (expected derived key {})",
                key, expected
            );
            return false;
        }
        debug!("Set master registry key: {}", key);
        self.master_registry_key = Some(key);
        true
    }

    /// Register a seller in the master registry via local-replica G-Set merge.
    ///
    /// Callers only pass proven registrations (our own, or a SellerRegistration
    /// whose envelope signer is the seller's identity), so a conflicting entry
    /// already in the replica (e.g. a squatter's, seeded from the DHT) is
    /// replaced rather than kept by arrival order.
    pub async fn register_seller(
        &mut self,
        seller_pubkey: &str,
        catalog_key: &str,
        signing_pubkey: &str,
    ) -> MarketResult<()> {
        if self.local_registry.sellers.iter().any(|e| {
            e.seller_pubkey == seller_pubkey
                && e.catalog_key == catalog_key
                && e.signing_pubkey == signing_pubkey
        }) {
            debug!("Seller already in local replica, skipping");
            return Ok(());
        }

        self.local_registry.add_seller(SellerEntry {
            seller_pubkey: seller_pubkey.to_string(),
            catalog_key: catalog_key.to_string(),
            registered_at: now_unix(),
            signing_pubkey: signing_pubkey.to_string(),
        });

        self.flush_registry_to_dht().await
    }

    /// Flush the local G-Set replica to the DHT.
    ///
    /// Opens the shared registry record, reads the current DHT state, merges our
    /// local replica on top, and writes the merged result back.  Best-effort: a
    /// failure here does not lose data because the local replica is the source of
    /// truth and will be flushed again on the next write.
    async fn flush_registry_to_dht(&self) -> MarketResult<()> {
        let registry_key = self
            .master_registry_key
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Master registry key not known yet".into()))?
            .clone();

        let routing_context = self.dht.routing_context()?;
        let _lease = lease_record(&registry_key).await;
        let _ = routing_context
            .open_dht_record(
                registry_key.clone(),
                Some(self.shared_keypair.clone()),
                None,
            )
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to open registry record: {e}")))?;

        // Read current DHT state and merge our local replica on top.
        let dht_data = routing_context
            .get_dht_value(registry_key.clone(), 0, true)
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to get registry value: {e}")));

        let dht_data = match dht_data {
            Ok(v) => v,
            Err(e) => {
                routing_context.close_dht_record(registry_key).await.ok();
                return Err(e);
            }
        };

        // Start from local replica (authoritative for entries this node owns),
        // then merge DHT data on top.  This ensures a fresh catalog key from
        // register_seller() is never overwritten by a stale DHT entry with the
        // same seller_pubkey from a previous session.
        let mut merged = self.local_registry.clone();
        if let Some(v) = dht_data {
            if !v.data().is_empty() {
                if let Ok(remote) = MarketRegistry::from_cbor(v.data()) {
                    merged.merge(&remote);
                }
            }
        }

        // Compare-and-merge loop. Every node writes this subkey with the shared
        // keypair, so concurrent flushes race at the same sequence number and the
        // DHT keeps only one of them. set_dht_value reports that by returning the
        // value the network kept; if it is not ours, merge it (G-Set, so nothing
        // is lost) and write again. Ignoring it silently dropped other nodes'
        // route/seller entries until their next periodic flush (~60s), leaving
        // peers unable to reach a seller for whole auctions.
        let write_result = async {
            for attempt in 1..=REGISTRY_FLUSH_MAX_ATTEMPTS {
                let data = merged.to_cbor().map_err(|e| {
                    MarketError::Serialization(format!("Failed to serialize registry: {e}"))
                })?;
                let kept = routing_context
                    .set_dht_value(registry_key.clone(), 0, data.clone(), None)
                    .await
                    .map_err(|e| MarketError::Dht(format!("Failed to write merged registry: {e}")))?;
                match kept {
                    None => return Ok(()),
                    Some(v) if v.data() == data.as_slice() => return Ok(()),
                    Some(v) => {
                        debug!(attempt, "Registry write lost a race, merging and retrying");
                        if let Ok(remote) = MarketRegistry::from_cbor(v.data()) {
                            merged.merge(&remote);
                        }
                    }
                }
            }
            Err(MarketError::Dht(format!(
                "Registry write kept losing to concurrent writers after {REGISTRY_FLUSH_MAX_ATTEMPTS} attempts"
            )))
        }
        .await;

        routing_context.close_dht_record(registry_key).await.ok();
        write_result?;

        info!(
            sellers = merged.sellers.len(),
            routes = merged.routes.len(),
            "Flushed local replica to DHT"
        );
        Ok(())
    }

    #[cfg(test)]
    pub(crate) const fn local_replica(&self) -> &MarketRegistry {
        &self.local_registry
    }

    /// Merge a remote registry snapshot into the local replica.
    /// Called on gossip receive (`SellerRegistration`, `RegistryAnnouncement`).
    pub fn merge_into_local(&mut self, remote: &MarketRegistry) {
        self.local_registry.merge(remote);
    }

    /// Merge a single seller entry into the local replica (gossip path).
    pub fn merge_seller_entry(&mut self, entry: SellerEntry) {
        self.local_registry.add_seller(entry);
    }

    /// Register (or update) this node's broadcast route via local-replica merge.
    pub async fn register_route(&mut self, node_id: &str, route_blob: Vec<u8>) -> MarketResult<()> {
        // The startup open may have given up (network not ready); retry it
        // here rather than fail every flush with "key not known yet".
        if self.master_registry_key.is_none() {
            let _ = self.ensure_master_registry().await?;
        }
        self.local_registry.add_route(RouteEntry {
            node_id: node_id.to_string(),
            route_blob,
            registered_at: now_unix(),
        });

        self.flush_registry_to_dht().await
    }

    /// Fetch all route blobs from the master registry, excluding the given node_id.
    ///
    /// Uses `force_refresh=true` to always get the latest registry from the
    /// network.  Without this, an early reader (e.g. the first node to start)
    /// caches an empty route list and never discovers peers that register later.
    pub async fn fetch_route_blobs(
        &mut self,
        exclude_node_id: &str,
    ) -> MarketResult<Vec<(String, Vec<u8>)>> {
        let registry = self.fetch_registry(true).await?;
        Ok(registry
            .routes
            .into_iter()
            .filter(|r| r.node_id != exclude_node_id)
            .map(|r| (r.node_id, r.route_blob))
            .collect())
    }

    /// Resolve a seller's registered Ed25519 signing key from the master registry.
    ///
    /// Returns `Ok(None)` when the seller is unknown or has no signing key set.
    pub async fn get_seller_signing_pubkey(
        &mut self,
        seller_pubkey: &str,
    ) -> MarketResult<Option<[u8; 32]>> {
        let registry = self.fetch_registry(true).await?;
        let Some(entry) = registry
            .sellers
            .iter()
            .find(|s| s.seller_pubkey == seller_pubkey)
        else {
            return Ok(None);
        };

        if entry.signing_pubkey.is_empty() || !entry.is_self_bound() {
            return Ok(None);
        }

        let decoded = hex::decode(&entry.signing_pubkey).map_err(|e| {
            MarketError::Serialization(format!(
                "Invalid seller signing key hex for '{seller_pubkey}': {e}"
            ))
        })?;
        let decoded_len = decoded.len();
        let key: [u8; 32] = decoded.try_into().map_err(|_| {
            MarketError::Serialization(format!(
                "Invalid seller signing key length for '{seller_pubkey}': expected 32 bytes, got {decoded_len}"
            ))
        })?;

        Ok(Some(key))
    }

    /// Get the master registry key (if known).
    pub fn master_registry_key(&self) -> Option<RecordKey> {
        self.master_registry_key.clone()
    }

    // ── Seller operations ────────────────────────────────────────────

    /// Create (or return existing) seller catalog DHT record.
    pub async fn get_or_create_seller_catalog(
        &mut self,
        seller_pubkey: &str,
    ) -> MarketResult<RecordKey> {
        if let Some(record) = &self.seller_catalog_record {
            return Ok(record.key.clone());
        }

        let routing_context = self.dht.routing_context()?;
        let schema = DHTSchema::dflt(1)
            .map_err(|e| MarketError::Dht(format!("Failed to create DHT schema: {e}")))?;

        let descriptor = routing_context
            .create_dht_record(CRYPTO_KIND_VLD0, schema, None)
            .await
            .map_err(|e| {
                MarketError::Dht(format!("Failed to create seller catalog record: {e}"))
            })?;

        let key = descriptor.key();
        let owner = descriptor.owner_keypair().ok_or_else(|| {
            MarketError::Dht("Seller catalog record missing owner keypair".into())
        })?;

        // Initialize with empty catalog; record stays open so the seller can
        // always read its own catalog from the local cache (no DHT round-trip).
        let empty = SellerCatalog {
            seller_pubkey: seller_pubkey.to_string(),
            listings: Vec::new(),
            version: 0,
        };
        let data = empty.to_cbor().map_err(|e| {
            MarketError::Serialization(format!("Failed to serialize empty catalog: {e}"))
        })?;
        routing_context
            .set_dht_value(key.clone(), 0, data, None)
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to set initial catalog value: {e}")))?;

        let record = OwnedDHTRecord { key, owner };
        info!("Created seller catalog at: {}", record.key);
        let catalog_key = record.key.clone();
        self.seller_catalog_record = Some(record);

        Ok(catalog_key)
    }

    /// Add a listing to the seller's own catalog.
    pub async fn add_listing_to_catalog(&self, entry: CatalogEntry) -> MarketResult<()> {
        let record = self
            .seller_catalog_record
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Seller catalog not created yet".into()))?;

        let routing_context = self.dht.routing_context()?;
        let _lease = lease_record(&record.key).await;
        let _ = routing_context
            .open_dht_record(record.key.clone(), Some(record.owner.clone()), None)
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to open catalog record: {e}")))?;

        let result = async {
            let value_data = routing_context
                .get_dht_value(record.key.clone(), 0, true)
                .await
                .map_err(|e| MarketError::Dht(format!("Failed to get catalog value: {e}")))?;

            let mut catalog = match value_data {
                Some(v) => SellerCatalog::from_cbor(v.data()).map_err(|e| {
                    MarketError::Serialization(format!("Failed to deserialize catalog: {e}"))
                })?,
                None => SellerCatalog::default(),
            };

            catalog.add_listing(entry);

            let data = catalog.to_cbor().map_err(|e| {
                MarketError::Serialization(format!("Failed to serialize catalog: {e}"))
            })?;
            routing_context
                .set_dht_value(record.key.clone(), 0, data, None)
                .await
                .map_err(|e| MarketError::Dht(format!("Failed to set catalog value: {e}")))?;

            info!(
                "Added listing to catalog, now has {} listings",
                catalog.listings.len()
            );
            Ok(())
        }
        .await;

        routing_context
            .close_dht_record(record.key.clone())
            .await
            .ok();
        result
    }

    // ── Discovery (all nodes) ────────────────────────────────────────

    /// Fetch the registry, returning the local G-Set replica.
    ///
    /// When `force_refresh` is `true`, the DHT is read first and merged into
    /// the local replica before returning; this is the "catch-up" path for
    /// discovery.  When `false`, the local replica is returned directly (no
    /// network round-trip).
    pub async fn fetch_registry(&mut self, force_refresh: bool) -> MarketResult<MarketRegistry> {
        if force_refresh {
            if let Some(key) = &self.master_registry_key {
                let key = key.clone();
                let routing_context = self.dht.routing_context()?;
                let lease = lease_record(&key).await;
                let _ = routing_context
                    .open_dht_record(key.clone(), Some(self.shared_keypair.clone()), None)
                    .await
                    .map_err(|e| {
                        MarketError::Dht(format!("Failed to open registry record: {e}"))
                    })?;

                let get_result = routing_context
                    .get_dht_value(key.clone(), 0, true)
                    .await
                    .map_err(|e| MarketError::Dht(format!("Failed to get registry value: {e}")));

                routing_context.close_dht_record(key).await.ok();
                drop(lease);

                let data = get_result?.map(|v| v.data().to_vec());

                if let Some(bytes) = data {
                    if !bytes.is_empty() {
                        match MarketRegistry::from_cbor(&bytes) {
                            Ok(remote) => {
                                debug!(
                                    remote_sellers = remote.sellers.len(),
                                    "Merged DHT registry into local replica"
                                );
                                self.local_registry.merge(&remote);
                            }
                            Err(e) => {
                                warn!("Registry data corrupted, ignoring DHT read: {}", e);
                            }
                        }
                    }
                }
            }
        }

        Ok(self.local_registry.clone())
    }

    /// Fetch a single seller's catalog from DHT.
    ///
    /// If this is our own catalog, open with the owner keypair so the local
    /// encrypted cache is readable. Other nodes open read-only (no keypair).
    pub async fn fetch_seller_catalog(
        &self,
        catalog_key: &RecordKey,
    ) -> MarketResult<SellerCatalog> {
        let routing_context = self.dht.routing_context()?;
        let lease = lease_record(catalog_key).await;
        let _ = routing_context
            .open_dht_record(
                catalog_key.clone(),
                None,
                crate::veilid::dht::read_only_open_options(),
            )
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to open catalog record: {e}")))?;

        let get_result = routing_context
            .get_dht_value(catalog_key.clone(), 0, true)
            .await
            .map_err(|e| MarketError::Dht(format!("Failed to get catalog value: {e}")));

        routing_context
            .close_dht_record(catalog_key.clone())
            .await
            .ok();
        drop(lease);

        let data = get_result?.map(|v| v.data().to_vec());

        match data {
            Some(bytes) if !bytes.is_empty() => match SellerCatalog::from_cbor(&bytes) {
                Ok(catalog) => {
                    debug!(
                        "Fetched catalog for seller '{}' with {} listings",
                        catalog.seller_pubkey,
                        catalog.listings.len()
                    );
                    Ok(catalog)
                }
                Err(e) => {
                    debug!("Catalog not yet readable (propagating): {}", e);
                    Ok(SellerCatalog::default())
                }
            },
            _ => {
                debug!("Catalog has no data yet");
                Ok(SellerCatalog::default())
            }
        }
    }

    /// Two-hop discovery: master registry → seller catalogs → flat listing list.
    pub async fn fetch_all_listings(&mut self) -> MarketResult<Vec<RegistryEntry>> {
        let registry = self.fetch_registry(true).await?;
        let mut all_listings = Vec::new();

        for seller in &registry.sellers {
            let catalog_key = match RecordKey::try_from(seller.catalog_key.as_str()) {
                Ok(key) => key,
                Err(e) => {
                    warn!(
                        "Skipping seller '{}': invalid catalog key '{}': {}",
                        seller.seller_pubkey, seller.catalog_key, e
                    );
                    continue;
                }
            };

            match self.fetch_seller_catalog(&catalog_key).await {
                Ok(catalog) => {
                    for entry in &catalog.listings {
                        all_listings.push(RegistryEntry {
                            key: entry.listing_key.clone(),
                            title: entry.title.clone(),
                            seller: seller.seller_pubkey.clone(),
                            reserve_price: entry.reserve_price,
                            auction_end: entry.auction_end,
                        });
                    }
                }
                Err(e) => {
                    warn!(
                        "Failed to fetch catalog for seller '{}': {}",
                        seller.seller_pubkey, e
                    );
                }
            }
        }

        info!(
            "Two-hop discovery: {} sellers, {} total listings",
            registry.sellers.len(),
            all_listings.len()
        );
        Ok(all_listings)
    }
}

// ── Tests ────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn market_registry_cbor_roundtrip() {
        let reg = MarketRegistry {
            sellers: vec![
                SellerEntry {
                    seller_pubkey: "pk1".to_string(),
                    catalog_key: "ck1".to_string(),
                    registered_at: 1000,
                    signing_pubkey: String::new(),
                },
                SellerEntry {
                    seller_pubkey: "pk2".to_string(),
                    catalog_key: "ck2".to_string(),
                    registered_at: 2000,
                    signing_pubkey: String::new(),
                },
            ],
            routes: Vec::new(),
            version: 5,
        };

        let bytes = reg.to_cbor().unwrap();
        let decoded = MarketRegistry::from_cbor(&bytes).unwrap();
        assert_eq!(decoded.sellers.len(), 2);
        assert_eq!(decoded.sellers[0].seller_pubkey, "pk1");
        assert_eq!(decoded.sellers[1].catalog_key, "ck2");
        assert_eq!(decoded.version, 5);
    }

    #[test]
    fn seller_catalog_cbor_roundtrip() {
        let catalog = SellerCatalog {
            seller_pubkey: "seller1".to_string(),
            listings: vec![CatalogEntry {
                listing_key: "lk1".to_string(),
                title: "Test".to_string(),
                reserve_price: 100,
                auction_end: 9999,
            }],
            version: 3,
        };

        let bytes = catalog.to_cbor().unwrap();
        let decoded = SellerCatalog::from_cbor(&bytes).unwrap();
        assert_eq!(decoded.seller_pubkey, "seller1");
        assert_eq!(decoded.listings.len(), 1);
        assert_eq!(decoded.listings[0].listing_key, "lk1");
        assert_eq!(decoded.version, 3);
    }

    #[test]
    fn market_registry_dedup() {
        let mut reg = MarketRegistry::default();
        reg.add_seller(SellerEntry {
            seller_pubkey: "pk1".to_string(),
            catalog_key: "ck1".to_string(),
            registered_at: 1000,
            signing_pubkey: String::new(),
        });
        assert_eq!(reg.sellers.len(), 1);
        assert_eq!(reg.version, 1);

        // Same pubkey, different catalog: should replace (not duplicate)
        reg.add_seller(SellerEntry {
            seller_pubkey: "pk1".to_string(),
            catalog_key: "ck1_updated".to_string(),
            registered_at: 2000,
            signing_pubkey: String::new(),
        });
        assert_eq!(reg.sellers.len(), 1);
        assert_eq!(reg.version, 2);
        assert_eq!(reg.sellers[0].catalog_key, "ck1_updated");

        // Different seller: should be added
        reg.add_seller(SellerEntry {
            seller_pubkey: "pk2".to_string(),
            catalog_key: "ck2".to_string(),
            registered_at: 3000,
            signing_pubkey: String::new(),
        });
        assert_eq!(reg.sellers.len(), 2);
        assert_eq!(reg.version, 3);
    }

    #[test]
    fn seller_catalog_dedup() {
        let mut catalog = SellerCatalog::default();
        catalog.add_listing(CatalogEntry {
            listing_key: "lk1".to_string(),
            title: "Item 1".to_string(),
            reserve_price: 50,
            auction_end: 9999,
        });
        assert_eq!(catalog.listings.len(), 1);
        assert_eq!(catalog.version, 1);

        // Duplicate: should be ignored
        catalog.add_listing(CatalogEntry {
            listing_key: "lk1".to_string(),
            title: "Item 1".to_string(),
            reserve_price: 50,
            auction_end: 9999,
        });
        assert_eq!(catalog.listings.len(), 1);
        assert_eq!(catalog.version, 1);
    }

    #[test]
    fn seller_catalog_cleanup_expired() {
        use crate::mocks::MockTime;

        let mut catalog = SellerCatalog {
            seller_pubkey: "s".to_string(),
            listings: vec![
                CatalogEntry {
                    listing_key: "expired".to_string(),
                    title: "Old".to_string(),
                    reserve_price: 10,
                    auction_end: 100, // way in the past
                },
                CatalogEntry {
                    listing_key: "active".to_string(),
                    title: "New".to_string(),
                    reserve_price: 20,
                    auction_end: 99_999_999, // far future
                },
            ],
            version: 0,
        };

        catalog.cleanup_expired_with_time(&MockTime::new(5000));
        assert_eq!(catalog.listings.len(), 1);
        assert_eq!(catalog.listings[0].listing_key, "active");
        assert_eq!(catalog.version, 1);
    }

    #[test]
    fn test_market_registry_max_sellers() {
        let mut reg = MarketRegistry::default();

        // Add 200 sellers (the cap)
        for i in 0..200u64 {
            reg.add_seller(SellerEntry {
                seller_pubkey: format!("pk{i}"),
                catalog_key: format!("ck{i}"),
                registered_at: i * 1000,
                signing_pubkey: String::new(),
            });
        }
        assert_eq!(reg.sellers.len(), 200);
        assert_eq!(reg.version, 200);

        // Try to add 201st seller: should be ignored
        reg.add_seller(SellerEntry {
            seller_pubkey: "pk200".to_string(),
            catalog_key: "ck200".to_string(),
            registered_at: 200_000,
            signing_pubkey: String::new(),
        });
        assert_eq!(reg.sellers.len(), 200);
        assert_eq!(reg.version, 200); // Version unchanged

        // Verify last seller is still the 199th one (0-indexed)
        assert_eq!(reg.sellers[199].seller_pubkey, "pk199");
    }

    #[test]
    fn test_seller_catalog_max_listings() {
        let mut catalog = SellerCatalog {
            seller_pubkey: "seller1".to_string(),
            listings: Vec::new(),
            version: 0,
        };

        // Add 200 listings (the cap)
        for i in 0..200u64 {
            catalog.add_listing(CatalogEntry {
                listing_key: format!("lk{i}"),
                title: format!("Item {i}"),
                reserve_price: i * 10,
                auction_end: 99_999 + i,
            });
        }
        assert_eq!(catalog.listings.len(), 200);
        assert_eq!(catalog.version, 200);

        // Try to add 201st listing: should be ignored
        catalog.add_listing(CatalogEntry {
            listing_key: "lk200".to_string(),
            title: "Item 200".to_string(),
            reserve_price: 2000,
            auction_end: 100_199,
        });
        assert_eq!(catalog.listings.len(), 200);
        assert_eq!(catalog.version, 200); // Version unchanged

        // Verify last listing is still the 199th one (0-indexed)
        assert_eq!(catalog.listings[199].listing_key, "lk199");
    }

    #[test]
    fn test_seller_catalog_listing_entries() {
        let mut catalog = SellerCatalog {
            seller_pubkey: "seller1".to_string(),
            listings: Vec::new(),
            version: 0,
        };

        let entry1 = CatalogEntry {
            listing_key: "lk1".to_string(),
            title: "Vintage Watch".to_string(),
            reserve_price: 500,
            auction_end: 10_000,
        };

        let entry2 = CatalogEntry {
            listing_key: "lk2".to_string(),
            title: "Rare Coin".to_string(),
            reserve_price: 1000,
            auction_end: 20_000,
        };

        catalog.add_listing(entry1.clone());
        catalog.add_listing(entry2.clone());

        assert_eq!(catalog.listings.len(), 2);
        assert_eq!(catalog.version, 2);

        // Verify first entry
        assert_eq!(catalog.listings[0].listing_key, "lk1");
        assert_eq!(catalog.listings[0].title, "Vintage Watch");
        assert_eq!(catalog.listings[0].reserve_price, 500);
        assert_eq!(catalog.listings[0].auction_end, 10_000);

        // Verify second entry
        assert_eq!(catalog.listings[1].listing_key, "lk2");
        assert_eq!(catalog.listings[1].title, "Rare Coin");
        assert_eq!(catalog.listings[1].reserve_price, 1000);
        assert_eq!(catalog.listings[1].auction_end, 20_000);

        // Test full roundtrip
        let bytes = catalog.to_cbor().unwrap();
        let decoded = SellerCatalog::from_cbor(&bytes).unwrap();

        assert_eq!(decoded.listings[0].listing_key, entry1.listing_key);
        assert_eq!(decoded.listings[0].title, entry1.title);
        assert_eq!(decoded.listings[1].listing_key, entry2.listing_key);
        assert_eq!(decoded.listings[1].title, entry2.title);
    }

    #[test]
    fn test_registry_entry_creation() {
        let entry = RegistryEntry {
            key: "listing_key_123".to_string(),
            title: "Test Item".to_string(),
            seller: "seller_pk_456".to_string(),
            reserve_price: 250,
            auction_end: 15_000,
        };

        assert_eq!(entry.key, "listing_key_123");
        assert_eq!(entry.title, "Test Item");
        assert_eq!(entry.seller, "seller_pk_456");
        assert_eq!(entry.reserve_price, 250);
        assert_eq!(entry.auction_end, 15_000);
    }

    #[test]
    fn test_market_registry_add_multiple_unique_sellers() {
        let mut reg = MarketRegistry::default();

        for i in 1..=10u64 {
            reg.add_seller(SellerEntry {
                seller_pubkey: format!("seller_{i}"),
                catalog_key: format!("catalog_{i}"),
                registered_at: i * 100,
                signing_pubkey: String::new(),
            });
        }

        assert_eq!(reg.sellers.len(), 10);
        assert_eq!(reg.version, 10);

        // Verify each seller is distinct
        for (idx, i) in (1..=10u64).enumerate() {
            assert_eq!(reg.sellers[idx].seller_pubkey, format!("seller_{i}"));
            assert_eq!(reg.sellers[idx].catalog_key, format!("catalog_{i}"));
            assert_eq!(reg.sellers[idx].registered_at, i * 100);
        }
    }

    #[test]
    fn test_seller_catalog_empty_cleanup() {
        use crate::mocks::MockTime;

        let mut catalog = SellerCatalog {
            seller_pubkey: "s".to_string(),
            listings: Vec::new(),
            version: 0,
        };

        // Cleanup on empty catalog should not change version
        catalog.cleanup_expired_with_time(&MockTime::new(5000));
        assert_eq!(catalog.listings.len(), 0);
        assert_eq!(catalog.version, 0);
    }

    #[test]
    fn test_seller_catalog_cleanup_no_expired() {
        use crate::mocks::MockTime;

        let mut catalog = SellerCatalog {
            seller_pubkey: "s".to_string(),
            listings: vec![
                CatalogEntry {
                    listing_key: "active1".to_string(),
                    title: "Item1".to_string(),
                    reserve_price: 10,
                    auction_end: 10_000, // Far in the future
                },
                CatalogEntry {
                    listing_key: "active2".to_string(),
                    title: "Item2".to_string(),
                    reserve_price: 20,
                    auction_end: 20_000, // Far in the future
                },
            ],
            version: 0,
        };

        // Cleanup at time 5000 (all auctions end after this + 1 hour)
        catalog.cleanup_expired_with_time(&MockTime::new(5000));
        assert_eq!(catalog.listings.len(), 2);
        assert_eq!(catalog.version, 0); // Version unchanged
    }

    #[test]
    fn test_seller_catalog_cleanup_all_expired() {
        use crate::mocks::MockTime;

        let mut catalog = SellerCatalog {
            seller_pubkey: "s".to_string(),
            listings: vec![
                CatalogEntry {
                    listing_key: "expired1".to_string(),
                    title: "Old1".to_string(),
                    reserve_price: 10,
                    auction_end: 100,
                },
                CatalogEntry {
                    listing_key: "expired2".to_string(),
                    title: "Old2".to_string(),
                    reserve_price: 20,
                    auction_end: 200,
                },
            ],
            version: 0,
        };

        // Cleanup at time 10000 (all auctions ended > 1 hour ago)
        catalog.cleanup_expired_with_time(&MockTime::new(10_000));
        assert_eq!(catalog.listings.len(), 0);
        assert_eq!(catalog.version, 1); // Version bumped
    }

    #[test]
    fn test_market_registry_version_increments() {
        let mut reg = MarketRegistry::default();
        assert_eq!(reg.version, 0);

        reg.add_seller(SellerEntry {
            seller_pubkey: "pk1".to_string(),
            catalog_key: "ck1".to_string(),
            registered_at: 1000,
            signing_pubkey: String::new(),
        });
        assert_eq!(reg.version, 1);

        reg.add_seller(SellerEntry {
            seller_pubkey: "pk2".to_string(),
            catalog_key: "ck2".to_string(),
            registered_at: 2000,
            signing_pubkey: String::new(),
        });
        assert_eq!(reg.version, 2);

        // Same pubkey: replaces entry, version increments
        reg.add_seller(SellerEntry {
            seller_pubkey: "pk1".to_string(),
            catalog_key: "ck1_new".to_string(),
            registered_at: 3000,
            signing_pubkey: String::new(),
        });
        assert_eq!(reg.version, 3);
    }

    #[test]
    fn test_seller_catalog_version_increments() {
        let mut catalog = SellerCatalog::default();
        assert_eq!(catalog.version, 0);

        catalog.add_listing(CatalogEntry {
            listing_key: "lk1".to_string(),
            title: "Item1".to_string(),
            reserve_price: 100,
            auction_end: 5000,
        });
        assert_eq!(catalog.version, 1);

        catalog.add_listing(CatalogEntry {
            listing_key: "lk2".to_string(),
            title: "Item2".to_string(),
            reserve_price: 200,
            auction_end: 6000,
        });
        assert_eq!(catalog.version, 2);

        // Duplicate: version should not increment
        catalog.add_listing(CatalogEntry {
            listing_key: "lk1".to_string(),
            title: "Item1".to_string(),
            reserve_price: 100,
            auction_end: 5000,
        });
        assert_eq!(catalog.version, 2);
    }

    #[test]
    fn test_derive_registry_keypair_deterministic() {
        let network_key = "test-network-key";
        let keypair1 = derive_registry_keypair(network_key);
        let keypair2 = derive_registry_keypair(network_key);

        // Same network key should produce same keypair
        assert_eq!(keypair1.kind(), keypair2.kind());
        assert_eq!(keypair1.value().key(), keypair2.value().key());
        assert_eq!(keypair1.value().secret(), keypair2.value().secret());
    }

    #[test]
    fn test_derive_registry_keypair_different_networks() {
        let keypair1 = derive_registry_keypair("network-1");
        let keypair2 = derive_registry_keypair("network-2");

        // Different network keys should produce different keypairs
        assert_ne!(keypair1.value().key(), keypair2.value().key());
        assert_ne!(keypair1.value().secret(), keypair2.value().secret());
    }

    /// Helper: replicate the key derivation logic for testing without RegistryOperations.
    fn compute_key_for_network(network_key: &str) -> RecordKey {
        let keypair = derive_registry_keypair(network_key);
        let owner_key: &[u8] = &keypair.value().key();
        let schema_data: [u8; 6] = [b'D', b'F', b'L', b'T', 1, 0];

        let mut hash_input = Vec::with_capacity(4 + owner_key.len() + schema_data.len());
        hash_input.extend_from_slice(b"VLD0");
        hash_input.extend_from_slice(owner_key);
        hash_input.extend_from_slice(&schema_data);

        let hash = blake3::hash(&hash_input);
        let opaque = BareOpaqueRecordKey::new(hash.as_bytes());
        RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::new(opaque, None))
    }

    #[test]
    fn test_compute_master_registry_key_deterministic() {
        let key1 = compute_key_for_network("test-network");
        let key2 = compute_key_for_network("test-network");
        assert_eq!(key1, key2);
    }

    #[test]
    fn test_compute_master_registry_key_different_networks() {
        let key1 = compute_key_for_network("network-a");
        let key2 = compute_key_for_network("network-b");
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_route_entry_add_and_dedup() {
        let mut reg = MarketRegistry::default();

        reg.add_route(RouteEntry {
            node_id: "node1".to_string(),
            route_blob: vec![1, 2, 3],
            registered_at: 1000,
        });
        assert_eq!(reg.routes.len(), 1);
        assert_eq!(reg.version, 1);

        // Update existing: should replace blob, not add second entry
        reg.add_route(RouteEntry {
            node_id: "node1".to_string(),
            route_blob: vec![4, 5, 6],
            registered_at: 2000,
        });
        assert_eq!(reg.routes.len(), 1);
        assert_eq!(reg.routes[0].route_blob, vec![4, 5, 6]);
        assert_eq!(reg.version, 2);

        // Different node: should add
        reg.add_route(RouteEntry {
            node_id: "node2".to_string(),
            route_blob: vec![7, 8, 9],
            registered_at: 3000,
        });
        assert_eq!(reg.routes.len(), 2);
        assert_eq!(reg.version, 3);
    }

    #[test]
    fn test_route_entry_cbor_roundtrip() {
        let mut reg = MarketRegistry::default();
        reg.add_route(RouteEntry {
            node_id: "n1".to_string(),
            route_blob: vec![10, 20, 30],
            registered_at: 500,
        });
        reg.add_seller(SellerEntry {
            seller_pubkey: "pk1".to_string(),
            catalog_key: "ck1".to_string(),
            registered_at: 600,
            signing_pubkey: String::new(),
        });

        let bytes = reg.to_cbor().unwrap();
        let decoded = MarketRegistry::from_cbor(&bytes).unwrap();
        assert_eq!(decoded.routes.len(), 1);
        assert_eq!(decoded.routes[0].node_id, "n1");
        assert_eq!(decoded.routes[0].route_blob, vec![10, 20, 30]);
        assert_eq!(decoded.sellers.len(), 1);
    }

    #[test]
    fn test_route_entry_backward_compat() {
        // Registry CBOR from before routes existed should deserialize with empty routes
        let old_reg = MarketRegistry {
            sellers: vec![SellerEntry {
                seller_pubkey: "pk1".to_string(),
                catalog_key: "ck1".to_string(),
                registered_at: 100,
                signing_pubkey: String::new(),
            }],
            routes: Vec::new(),
            version: 1,
        };
        let bytes = old_reg.to_cbor().unwrap();
        let decoded = MarketRegistry::from_cbor(&bytes).unwrap();
        assert!(decoded.routes.is_empty());
        assert_eq!(decoded.sellers.len(), 1);
    }

    #[test]
    fn test_route_entry_max_cap() {
        let mut reg = MarketRegistry::default();
        for i in 0..200u64 {
            reg.add_route(RouteEntry {
                node_id: format!("node{i}"),
                route_blob: vec![u8::try_from(i % 256).unwrap()],
                registered_at: i,
            });
        }
        assert_eq!(reg.routes.len(), 200);

        // 201st should be ignored
        reg.add_route(RouteEntry {
            node_id: "node200".to_string(),
            route_blob: vec![200],
            registered_at: 200,
        });
        assert_eq!(reg.routes.len(), 200);
    }

    fn bound_and_squatter_entries() -> (SellerEntry, SellerEntry) {
        use crate::veilid::identity::identity_public_key;
        let victim_sk = ed25519_dalek::SigningKey::generate(&mut rand::thread_rng());
        let attacker_sk = ed25519_dalek::SigningKey::generate(&mut rand::thread_rng());
        let victim = identity_public_key(&victim_sk).to_string();
        let genuine = SellerEntry {
            seller_pubkey: victim.clone(),
            catalog_key: "genuine-catalog".into(),
            registered_at: 2000,
            signing_pubkey: hex::encode(victim_sk.verifying_key().to_bytes()),
        };
        let squatter = SellerEntry {
            seller_pubkey: victim,
            catalog_key: "attacker-catalog".into(),
            registered_at: 1000,
            signing_pubkey: hex::encode(attacker_sk.verifying_key().to_bytes()),
        };
        assert!(genuine.is_self_bound() && !squatter.is_self_bound());
        (genuine, squatter)
    }

    /// F1(a): a squatter's entry seen first must lose to the seller's own
    /// (identity-bound) entry on merge, in either order.
    #[test]
    fn merge_bound_seller_entry_replaces_squatter() {
        let (genuine, squatter) = bound_and_squatter_entries();
        let with = |e: &SellerEntry| MarketRegistry {
            sellers: vec![e.clone()],
            ..Default::default()
        };

        let mut a = with(&squatter);
        a.merge(&with(&genuine));
        let mut b = with(&genuine);
        b.merge(&with(&squatter));
        for reg in [a, b] {
            assert_eq!(reg.sellers.len(), 1);
            assert_eq!(reg.sellers[0].catalog_key, "genuine-catalog");
        }
    }

    /// F1(a): a proven registration must replace a squatted entry already in
    /// the local replica instead of being skipped (first-registration-wins).
    #[tokio::test]
    async fn register_seller_replaces_squatted_entry() {
        let (genuine, squatter) = bound_and_squatter_entries();
        let veilid = crate::mocks::OfflineVeilid::start().await;
        let mut ops = RegistryOperations::new(DHTOperations::new(veilid.api.clone()), "unit");
        ops.merge_into_local(&MarketRegistry {
            sellers: vec![squatter],
            ..Default::default()
        });

        // The DHT flush fails offline (no master registry key); the local
        // replica is what matters here.
        let _ = ops
            .register_seller(
                &genuine.seller_pubkey,
                &genuine.catalog_key,
                &genuine.signing_pubkey,
            )
            .await;
        let sellers = &ops.local_replica().sellers;
        assert_eq!(sellers.len(), 1);
        assert_eq!(sellers[0].catalog_key, "genuine-catalog");
        drop(ops);
        veilid.shutdown().await;
    }
}
