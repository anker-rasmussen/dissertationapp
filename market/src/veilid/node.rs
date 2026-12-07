//! Veilid node lifecycle: configuration, startup, network attachment, and shutdown.
//!
//! [`VeilidNode`] wraps the Veilid API with market-specific configuration (devnet
//! bootstrap, port offsets, capability flags). [`DevNetConfig`] holds devnet parameters
//! (network key, bootstrap IPs, port offset).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::error::{MarketError, MarketResult};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};
use veilid_core::{
    api_startup, AttachmentState, UpdateCallback, VeilidAPI, VeilidAPIError, VeilidConfig,
    VeilidConfigAddressType, VeilidConfigCapabilities, VeilidConfigNetwork,
    VeilidConfigProtectedStore, VeilidConfigProtocol, VeilidConfigRoutingTable, VeilidConfigTCP,
    VeilidConfigTableStore, VeilidConfigUDP, VeilidConfigWS, VeilidStateAttachment,
    VeilidStateAttachmentCondition, VeilidUpdate, VEILID_CAPABILITY_SIGNAL,
    VEILID_CAPABILITY_VALIDATE_DIAL_INFO,
};

/// Snapshot of Veilid node connectivity: attachment status, peer count, and node IDs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeState {
    pub is_attached: bool,
    /// Attachment level; `Ord` from least to most attached since Veilid 0.5.8.
    pub attachment_state: AttachmentState,
    pub peer_count: usize,
    pub node_ids: Vec<String>,
    /// Reliable peers in the routing table (from Attachment updates).
    pub reliable_peer_count: u64,
    /// Veilid's smoothed estimate of total reachable network size.
    pub estimated_network_size: u64,
    /// Median p75 latency across reliable peers, in milliseconds.
    pub median_latency_ms: Option<u64>,
}

/// Configuration for connecting to the local Docker devnet.
///
/// Default: 20-node devnet (1 bootstrap + 19 regular), market nodes start at offset 20.
/// Port formula: `5150 + offset`, IP formula: `1.2.3.(offset + 1)`.
#[derive(Debug, Clone)]
pub struct DevNetConfig {
    pub network_key: String,
    pub bootstrap_nodes: Vec<String>,
    /// Port offset from base port 5150 (0=bootstrap, 1-19=devnet nodes, 20+=market instances)
    pub port_offset: u16,
    /// Override listen address (e.g., "0.0.0.0" for tailnet). Default: "127.0.0.1".
    pub listen_addr: Option<String>,
    /// Override public address advertised to peers (e.g., "100.64.0.1:5180").
    /// When `None`, computed as `1.2.3.(offset+1):port`.
    pub public_addr: Option<String>,
}

impl DevNetConfig {
    /// Construct devnet config from a [`MarketConfig`](crate::config::MarketConfig), avoiding
    /// duplicate env-var parsing.
    pub fn from_market_config(config: &crate::config::MarketConfig) -> Self {
        Self {
            network_key: config.network_key.clone(),
            bootstrap_nodes: config.bootstrap_nodes.clone(),
            port_offset: config.node_offset,
            listen_addr: config.listen_addr.clone(),
            public_addr: config.public_addr.clone(),
        }
    }
}

/// Manages the Veilid node lifecycle: startup, network attachment, update polling, and shutdown.
///
/// Wraps `VeilidAPI` and exposes a channel of `VeilidUpdate` events for the
/// coordinator to consume. Supports both public network and devnet configurations.
pub struct VeilidNode {
    api: Option<VeilidAPI>,
    /// Latest connectivity snapshot, written by the update callback; a watch
    /// channel so callers can await a state change instead of polling.
    state: watch::Sender<NodeState>,
    data_dir: PathBuf,
    devnet_config: Option<DevNetConfig>,
    /// Whether to use insecure (unencrypted) protected storage.
    /// Defaults to `false` for production safety; set to `true` for devnet/test.
    insecure_storage: bool,
    /// Ed25519 keypair used as this node's VLD0 Veilid identity *and* as the
    /// market signing key, so node ID == envelope signer (identity binding).
    identity: ed25519_dalek::SigningKey,
    /// Unbounded so the update callback never drops a `VeilidUpdate`: Veilid
    /// calls it synchronously and cannot be back-pressured, and a dropped
    /// `AppCall` leaves the remote peer waiting out its full RPC timeout.
    update_tx: mpsc::UnboundedSender<VeilidUpdate>,
    update_rx: Option<mpsc::UnboundedReceiver<VeilidUpdate>>,
}

impl VeilidNode {
    /// Create a new node with the given data directory and market configuration.
    ///
    /// The node gets a fresh random identity; chain
    /// [`with_persistent_identity`](Self::with_persistent_identity) to reuse one
    /// across runs.
    pub fn new(data_dir: PathBuf, config: &crate::config::MarketConfig) -> Self {
        let (update_tx, update_rx) = mpsc::unbounded_channel();
        Self {
            api: None,
            state: watch::Sender::new(NodeState::default()),
            data_dir,
            devnet_config: None,
            insecure_storage: config.insecure_storage,
            identity: ed25519_dalek::SigningKey::generate(&mut rand::thread_rng()),
            update_tx,
            update_rx: Some(update_rx),
        }
    }

    /// The signing key whose public half is this node's VLD0 node ID; pass it
    /// to [`AuctionCoordinator::new`](crate::AuctionCoordinator::new).
    pub const fn identity_signing_key(&self) -> &ed25519_dalek::SigningKey {
        &self.identity
    }

    /// Load this node's identity from `<data_dir>/${IDENTITY_SEED_FILE}`,
    /// creating it on first use, so the node ID survives restarts.
    ///
    /// The identity must be in the Veilid config before `api_startup`, so it
    /// cannot live in Veilid's protected store (only reachable after startup);
    /// it is a raw 32-byte Ed25519 seed in an owner-only (0600) file instead,
    /// and a file other users can read or write is refused.
    ///
    /// [`IDENTITY_SEED_FILE`]: crate::config::IDENTITY_SEED_FILE
    pub fn with_persistent_identity(mut self) -> MarketResult<Self> {
        let path = self.data_dir.join(crate::config::IDENTITY_SEED_FILE);
        self.identity = load_or_create_identity(&path)?;
        info!("Using persistent node identity from {}", path.display());
        Ok(self)
    }

    /// Configure this node to connect to the local devnet (requires LD_PRELOAD).
    #[must_use]
    pub fn with_devnet(mut self, config: DevNetConfig) -> Self {
        self.devnet_config = Some(config);
        self
    }

    /// Explicitly set whether to use insecure (unencrypted) protected storage.
    ///
    /// In production this should remain `false` (the default).
    /// For devnet or testing, chain `.with_insecure_storage(true)` explicitly.
    #[must_use]
    pub const fn with_insecure_storage(mut self, insecure: bool) -> Self {
        self.insecure_storage = insecure;
        self
    }

    /// Start the Veilid node: initialise the API, configure networking, and attach.
    #[allow(clippy::too_many_lines)]
    pub async fn start(&mut self) -> MarketResult<()> {
        info!("Starting Veilid node...");

        if self.insecure_storage {
            warn!(
                "Insecure (unencrypted) protected storage is ENABLED. \
                 Do not use this setting in production."
            );
        }

        let protected_store_dir = self.data_dir.join("protected_store");
        let table_store_dir = self.data_dir.join("table_store");

        // Create directories if they don't exist
        std::fs::create_dir_all(&protected_store_dir).map_err(|e| {
            MarketError::Config(format!("Failed to create protected_store directory: {e}"))
        })?;
        std::fs::create_dir_all(&table_store_dir).map_err(|e| {
            MarketError::Config(format!("Failed to create table_store directory: {e}"))
        })?;

        // Build network config based on whether we're connecting to devnet
        let mut network_config = if let Some(devnet) = &self.devnet_config {
            // Calculate our port and addresses.
            // Two modes:
            //   1. listen_addr/public_addr overridden → tailnet mode (real IPs, no libipspoof)
            //   2. Defaults → localhost mode (fake 1.2.3.X IPs, needs libipspoof)
            // If public_addr is set (e.g. from playground exec), extract port from it.
            // Otherwise compute from the hardcoded base port.
            let port = devnet
                .public_addr
                .as_ref()
                .and_then(|a| a.rsplit_once(':'))
                .and_then(|(_, p)| p.parse::<u16>().ok())
                .unwrap_or(5150 + devnet.port_offset);
            let listen_addr = devnet.listen_addr.as_ref().map_or_else(
                || format!("127.0.0.1:{port}"),
                |addr| format!("{addr}:{port}"),
            );
            let public_addr = devnet
                .public_addr
                .clone()
                .unwrap_or_else(|| format!("1.2.3.{}:{port}", devnet.port_offset + 1));

            info!(
                "Configuring for devnet: key={}, bootstrap={:?}, listen={}, public={}",
                devnet.network_key, devnet.bootstrap_nodes, listen_addr, public_addr
            );

            VeilidConfigNetwork {
                network_key_password: Some(devnet.network_key.clone()),
                detect_address_changes: Some(false), // Static addresses for devnet
                // IPv4 only: devnet addresses are all spoofed 1.2.3.x. Allowing IPv6 lets
                // connections use the host's real global address, bypassing ipspoof; all
                // nodes then share one IPv6-prefix address-filter bucket and connection
                // storms trip its rate limit, stalling replies for tens of seconds.
                address_types: vec![VeilidConfigAddressType::Ipv4],
                routing_table: VeilidConfigRoutingTable {
                    bootstrap: devnet.bootstrap_nodes.clone(),
                    bootstrap_keys: vec![], // No signature verification for devnet
                    ..Default::default()
                },
                protocol: VeilidConfigProtocol {
                    udp: VeilidConfigUDP {
                        enabled: true,
                        listen_address: listen_addr.clone(),
                        public_address: Some(public_addr.clone()),
                    },
                    tcp: VeilidConfigTCP {
                        connect: true,
                        listen: true,
                        listen_address: listen_addr.clone(),
                        public_address: Some(public_addr),
                    },
                    ws: VeilidConfigWS {
                        connect: false, // No WS anywhere in devnet; outbound WS would demand an unsatisfiable relay
                        listen: false, // Disabled in devnet to avoid conflicting with TCP on same port
                        listen_address: listen_addr,
                        path: "ws".to_string(),
                        url: None,
                    },
                },
                ..Default::default()
            }
        } else {
            info!("Configuring for public Veilid network");
            VeilidConfigNetwork::default()
        };

        // Our node identity is the market signing key (see identity.rs).
        let (public_keys, secret_keys) = super::identity::node_identity_keys(&self.identity);
        network_config.max_connections = crate::config::VEILID_MAX_CONNECTIONS;
        network_config.routing_table.public_keys = public_keys;
        network_config.routing_table.secret_keys = secret_keys;

        // For devnet, disable capabilities not needed by market nodes.
        // RELAY is left enabled so safe routing works (all 19 regular devnet
        // nodes are relay-capable, and market nodes need to construct safe routes).
        let capabilities = if self.devnet_config.is_some() {
            VeilidConfigCapabilities {
                disable: vec![
                    VEILID_CAPABILITY_SIGNAL,
                    VEILID_CAPABILITY_VALIDATE_DIAL_INFO,
                ],
            }
        } else {
            VeilidConfigCapabilities::default()
        };

        let namespace = self
            .data_dir
            .file_name()
            .and_then(|s| s.to_str())
            .map_or_else(
                || "smpc-auction".to_string(),
                |s| format!("smpc-auction-{s}"),
            );

        let config = VeilidConfig {
            program_name: "market".into(),
            namespace,
            capabilities,
            protected_store: VeilidConfigProtectedStore {
                always_use_insecure_storage: self.insecure_storage,
                directory: protected_store_dir.to_string_lossy().to_string(),
                ..Default::default()
            },
            table_store: VeilidConfigTableStore {
                directory: table_store_dir.to_string_lossy().to_string(),
                ..Default::default()
            },
            network: network_config,
            ..Default::default()
        };

        let update_callback = update_callback(self.state.clone(), self.update_tx.clone());

        let api = api_startup(update_callback, config).await.map_err(|e| {
            error!("Veilid API startup failed: {:?}", e);
            MarketError::Network(format!("Failed to start Veilid API: {e}"))
        })?;

        self.api = Some(api);
        info!("Veilid node started successfully");

        Ok(())
    }

    pub async fn attach(&self) -> MarketResult<()> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Veilid node not started".into()))?;
        debug!("Attaching to Veilid network...");
        api.attach().await?;
        debug!("Attached to network");
        Ok(())
    }

    /// Detach from the network; detaching an already-detached node succeeds.
    pub async fn detach(&self) -> MarketResult<()> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Veilid node not started".into()))?;
        debug!("Detaching from Veilid network...");
        // Since Veilid 0.5.8, detach() on an already-detached node fails with
        // "Not attached". Checking get_state() first would race with a
        // concurrent detach, so call it and treat that error as success.
        match api.detach().await {
            Ok(()) => debug!("Detached from network"),
            Err(e) if is_not_attached_error(&e) => debug!("Already detached from Veilid network"),
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    /// Wait until the node is attached at any strength (the same test as
    /// [`NodeState::is_attached`]), or until `timeout` elapses.
    ///
    /// Unlike Veilid's default condition, PublicInternet readiness is not
    /// required: devnet nodes are usable as soon as they attach.
    ///
    /// # Errors
    /// [`MarketError::Timeout`] once `timeout` elapses; other errors if the
    /// node is not started or the API shuts down while waiting.
    pub async fn wait_for_attachment(
        &self,
        timeout: Duration,
    ) -> MarketResult<VeilidStateAttachment> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Veilid node not started".into()))?;
        api.wait_for_attachment_condition(Some(ATTACHED_ANY), Some(timeout))
            .await
            .map_err(|e| match e {
                VeilidAPIError::Timeout => MarketError::Timeout(format!(
                    "network attachment not reached within {}s",
                    timeout.as_secs()
                )),
                e => e.into(),
            })
    }

    /// Wait until the node state satisfies `pred`, or until `timeout` elapses.
    ///
    /// Returns the state that satisfied `pred`, or `None` on timeout. For
    /// conditions Veilid's attachment state does not cover, such as a peer count.
    pub async fn wait_for_state(
        &self,
        timeout: Duration,
        mut pred: impl FnMut(&NodeState) -> bool,
    ) -> Option<NodeState> {
        let mut rx = self.state.subscribe();
        // The sender lives in `self`, so wait_for cannot fail with RecvError.
        let state = tokio::time::timeout(timeout, rx.wait_for(|s| pred(s)))
            .await
            .ok()?
            .ok()
            .map(|s| s.clone());
        state
    }

    /// Detach from the network and shut down the Veilid API.
    pub async fn shutdown(&mut self) -> MarketResult<()> {
        if let Some(api) = self.api.take() {
            info!("Shutting down Veilid node...");
            api.shutdown().await;
            info!("Veilid node shut down");
        }
        Ok(())
    }

    pub const fn api(&self) -> Option<&VeilidAPI> {
        self.api.as_ref()
    }

    pub fn state(&self) -> NodeState {
        self.state.borrow().clone()
    }

    pub const fn take_update_receiver(&mut self) -> Option<mpsc::UnboundedReceiver<VeilidUpdate>> {
        self.update_rx.take()
    }

    /// Create a DHT operations handle for this node.
    /// Returns None if the node hasn't been started yet.
    pub fn dht_operations(&self) -> Option<crate::veilid::dht::DHTOperations> {
        self.api
            .as_ref()
            .map(|api| crate::veilid::dht::DHTOperations::new(api.clone()))
    }
}

/// Any attached strength, like [`AttachmentState::is_attached`].
const ATTACHED_ANY: VeilidStateAttachmentCondition = VeilidStateAttachmentCondition {
    opt_min_state: Some(AttachmentState::AttachedWeak),
    opt_max_state: None,
    opt_public_internet_ready: None,
    opt_local_network_ready: None,
};

/// Whether `e` is the error Veilid 0.5.8+ returns when detaching a node that
/// is not attached.
fn is_not_attached_error(e: &VeilidAPIError) -> bool {
    matches!(e, VeilidAPIError::Generic { message } if message == "Not attached")
}

/// Build the Veilid update callback: record connectivity in `state` and
/// forward every update, unmodified and in order, to `update_tx`.
///
/// Veilid invokes this synchronously from its own tasks, so it must not block;
/// the unbounded channel lets it hand off without blocking or dropping.
fn update_callback(
    state: watch::Sender<NodeState>,
    update_tx: mpsc::UnboundedSender<VeilidUpdate>,
) -> UpdateCallback {
    Arc::new(move |update: VeilidUpdate| {
        match &update {
            VeilidUpdate::Network(network) => {
                let node_ids: Vec<String> = network
                    .node_ids
                    .iter()
                    .map(std::string::ToString::to_string)
                    .collect();
                debug!(
                    "Network update: {} peers, node_ids: {:?}",
                    network.peers.len(),
                    node_ids
                );
                state.send_modify(|st| {
                    st.peer_count = network.peers.len();
                    st.node_ids = node_ids;
                });
            }
            VeilidUpdate::Attachment(attachment) => {
                let median_latency_ms = attachment.median_latency.map(|d| d.as_u64() / 1000);
                state.send_modify(|s| {
                    s.is_attached = attachment.state.is_attached();
                    s.attachment_state = attachment.state;
                    s.reliable_peer_count = attachment.reliable_peer_count.as_u64();
                    s.estimated_network_size = attachment.estimated_network_size.as_u64();
                    s.median_latency_ms = median_latency_ms;
                });
                info!(
                    "Attachment state: {:?} (reliable peers: {}, est. network size: {}, median latency: {})",
                    attachment.state,
                    attachment.reliable_peer_count,
                    attachment.estimated_network_size,
                    median_latency_ms.map_or_else(|| "n/a".to_string(), |ms| format!("{ms}ms")),
                );
            }
            VeilidUpdate::AppMessage(msg) => {
                debug!("Received app message: {} bytes", msg.message().len());
            }
            VeilidUpdate::RouteChange(change) => {
                warn!("Route change: {:?}", change);
            }
            VeilidUpdate::Shutdown => {
                info!("Veilid shutdown signal received");
            }
            _ => {
                debug!("Veilid update: {:?}", update);
            }
        }
        // Forward to the coordinator. Fails only once the receiver is gone
        // (shutdown), when there is nobody left to deliver to.
        if update_tx.send(update).is_err() {
            debug!("Veilid update receiver closed, discarding update");
        }
    })
}

/// Load the Ed25519 seed at `path`, or generate one and save it there with
/// owner-only permissions if the file does not exist.
fn load_or_create_identity(path: &Path) -> MarketResult<ed25519_dalek::SigningKey> {
    use std::io::{ErrorKind, Read, Write};

    let open_err =
        |e: std::io::Error| MarketError::Config(format!("identity file {}: {e}", path.display()));

    match std::fs::File::open(path) {
        Ok(mut f) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = f.metadata().map_err(open_err)?.permissions().mode();
                if mode & 0o077 != 0 {
                    return Err(MarketError::Config(format!(
                        "identity file {} has mode {:o}; it must be readable by its owner only \
                         (chmod 600)",
                        path.display(),
                        mode & 0o777
                    )));
                }
            }
            let mut seed = ed25519_dalek::SecretKey::default();
            let mut extra = [0u8; 1];
            f.read_exact(&mut seed).map_err(open_err)?;
            if f.read(&mut extra).map_err(open_err)? != 0 {
                return Err(MarketError::Config(format!(
                    "identity file {} is longer than a 32-byte seed",
                    path.display()
                )));
            }
            Ok(ed25519_dalek::SigningKey::from_bytes(&seed))
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir).map_err(open_err)?;
            }
            let key = ed25519_dalek::SigningKey::generate(&mut rand::thread_rng());
            let mut options = std::fs::OpenOptions::new();
            // create_new: never overwrite an identity another process just wrote.
            options.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            let mut f = options.open(path).map_err(open_err)?;
            f.write_all(key.as_bytes()).map_err(open_err)?;
            f.sync_all().map_err(open_err)?;
            info!(
                "Generated new persistent node identity at {}",
                path.display()
            );
            Ok(key)
        }
        Err(e) => Err(open_err(e)),
    }
}

impl Drop for VeilidNode {
    fn drop(&mut self) {
        if self.api.is_some() {
            error!("VeilidNode dropped without calling shutdown()! This may cause resource leaks.");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use veilid_core::{OperationId, VeilidAppCall, VeilidAppMessage};

    fn temp_dir(tag: &str) -> PathBuf {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "market-node-test-{tag}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn attachment_update(state: AttachmentState) -> VeilidUpdate {
        VeilidUpdate::Attachment(Box::new(VeilidStateAttachment {
            state,
            ..Default::default()
        }))
    }

    /// Veilid can deliver far more updates than the old bounded channel held
    /// (4096) before the consumer runs; every one, AppCalls included, must
    /// arrive in order.
    #[test]
    fn update_callback_forwards_burst_without_dropping() {
        const BURST: u64 = 20_000;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let callback = update_callback(watch::Sender::new(NodeState::default()), tx);

        for i in 0..BURST {
            let payload = i.to_le_bytes().to_vec();
            callback(if i % 2 == 0 {
                VeilidUpdate::AppCall(Box::new(VeilidAppCall::new(
                    None,
                    None,
                    payload,
                    OperationId::new(i),
                )))
            } else {
                VeilidUpdate::AppMessage(Box::new(VeilidAppMessage::new(None, None, payload)))
            });
        }

        for i in 0..BURST {
            match rx.try_recv().expect("update dropped") {
                VeilidUpdate::AppCall(call) => {
                    assert_eq!(i % 2, 0);
                    assert_eq!(call.id(), OperationId::new(i));
                    assert_eq!(call.message(), i.to_le_bytes());
                }
                VeilidUpdate::AppMessage(msg) => {
                    assert_eq!(i % 2, 1);
                    assert_eq!(msg.message(), i.to_le_bytes());
                }
                other => panic!("unexpected update {other:?}"),
            }
        }
        assert!(rx.try_recv().is_err(), "no extra updates");
    }

    #[test]
    fn update_callback_survives_closed_receiver() {
        let (tx, rx) = mpsc::unbounded_channel();
        let state = watch::Sender::new(NodeState::default());
        let callback = update_callback(state.clone(), tx);
        drop(rx);
        callback(attachment_update(AttachmentState::AttachedFair));
        assert!(
            state.borrow().is_attached,
            "state still tracked after shutdown"
        );
    }

    #[test]
    fn update_callback_tracks_attachment_state() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let state = watch::Sender::new(NodeState::default());
        let callback = update_callback(state.clone(), tx);

        callback(attachment_update(AttachmentState::AttachedGood));
        assert!(state.borrow().is_attached);
        assert_eq!(
            state.borrow().attachment_state,
            AttachmentState::AttachedGood
        );

        callback(attachment_update(AttachmentState::Detached));
        assert!(!state.borrow().is_attached);
    }

    #[tokio::test]
    async fn wait_for_state_wakes_on_update_and_times_out() {
        let mut node = VeilidNode::new(temp_dir("wait"), &crate::config::MarketConfig::default());
        let rx = node.take_update_receiver();
        let callback = update_callback(node.state.clone(), node.update_tx.clone());

        assert!(node
            .wait_for_state(Duration::from_millis(20), |s| s.is_attached)
            .await
            .is_none());

        let fire = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            callback(attachment_update(AttachmentState::AttachedWeak));
        });
        let state = node
            .wait_for_state(Duration::from_secs(5), |s| s.is_attached)
            .await
            .expect("attachment observed");
        assert_eq!(state.attachment_state, AttachmentState::AttachedWeak);
        fire.await.unwrap();
        drop(rx);
    }

    #[test]
    fn attached_any_matches_node_state_is_attached() {
        for state in [
            AttachmentState::Detached,
            AttachmentState::Attaching,
            AttachmentState::AttachedWeak,
            AttachmentState::AttachedFull,
            AttachmentState::AttachedFair,
            AttachmentState::AttachedGood,
            AttachmentState::AttachedStrong,
            AttachmentState::Detaching,
        ] {
            let attachment = VeilidStateAttachment {
                state,
                ..Default::default()
            };
            assert_eq!(
                ATTACHED_ANY.is_satisfied_by(&attachment),
                state.is_attached(),
                "{state:?}"
            );
        }
    }

    #[test]
    fn not_attached_error_is_recognised() {
        assert!(is_not_attached_error(&VeilidAPIError::generic(
            "Not attached"
        )));
        assert!(!is_not_attached_error(&VeilidAPIError::generic(
            "Already attached"
        )));
        assert!(!is_not_attached_error(&VeilidAPIError::Timeout));
    }

    #[test]
    fn persistent_identity_is_created_owner_only_and_reloaded() {
        let dir = temp_dir("identity");
        let path = dir.join(crate::config::IDENTITY_SEED_FILE);

        let first = load_or_create_identity(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        assert_eq!(std::fs::read(&path).unwrap(), first.as_bytes());

        let second = load_or_create_identity(&path).unwrap();
        assert_eq!(first.as_bytes(), second.as_bytes());

        let node = VeilidNode::new(dir.clone(), &crate::config::MarketConfig::default())
            .with_persistent_identity()
            .unwrap();
        assert_eq!(node.identity_signing_key().as_bytes(), first.as_bytes());

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn fresh_identity_by_default() {
        let config = crate::config::MarketConfig::default();
        let a = VeilidNode::new(temp_dir("fresh"), &config);
        let b = VeilidNode::new(temp_dir("fresh"), &config);
        assert_ne!(
            a.identity_signing_key().as_bytes(),
            b.identity_signing_key().as_bytes()
        );
    }

    #[test]
    fn persistent_identity_rejects_bad_files() {
        let dir = temp_dir("identity-bad");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(crate::config::IDENTITY_SEED_FILE);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::write(&path, [7u8; 32]).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
            assert!(
                load_or_create_identity(&path).is_err(),
                "group/world-readable"
            );
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            assert!(load_or_create_identity(&path).is_ok());
        }

        for len in [31, 33] {
            std::fs::write(&path, vec![7u8; len]).unwrap();
            assert!(load_or_create_identity(&path).is_err(), "{len}-byte file");
        }

        std::fs::remove_dir_all(&dir).unwrap();
    }
}
