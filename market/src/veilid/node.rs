//! Veilid node lifecycle: configuration, startup, network attachment, and shutdown.
//!
//! [`VeilidNode`] wraps the Veilid API with market-specific configuration (devnet
//! bootstrap, port offsets, capability flags). [`DevNetConfig`] holds devnet parameters
//! (network key, bootstrap IPs, port offset).

use std::path::PathBuf;
use std::sync::Arc;

use crate::error::{MarketError, MarketResult};
use parking_lot::RwLock;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};
use veilid_core::{
    api_startup, AttachmentState, VeilidAPI, VeilidConfig, VeilidConfigAddressType,
    VeilidConfigCapabilities, VeilidConfigNetwork, VeilidConfigProtectedStore,
    VeilidConfigProtocol, VeilidConfigRoutingTable, VeilidConfigTCP, VeilidConfigTableStore,
    VeilidConfigUDP, VeilidConfigWS, VeilidUpdate, VEILID_CAPABILITY_SIGNAL,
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
    state: Arc<RwLock<NodeState>>,
    data_dir: PathBuf,
    devnet_config: Option<DevNetConfig>,
    /// Whether to use insecure (unencrypted) protected storage.
    /// Defaults to `false` for production safety; set to `true` for devnet/test.
    insecure_storage: bool,
    /// Ed25519 keypair used as this node's VLD0 Veilid identity *and* as the
    /// market signing key, so node ID == envelope signer (identity binding).
    identity: ed25519_dalek::SigningKey,
    update_tx: mpsc::Sender<VeilidUpdate>,
    update_rx: Option<mpsc::Receiver<VeilidUpdate>>,
}

impl VeilidNode {
    /// Create a new node with the given data directory and market configuration.
    pub fn new(data_dir: PathBuf, config: &crate::config::MarketConfig) -> Self {
        let (update_tx, update_rx) = mpsc::channel(config.update_channel_capacity);
        Self {
            api: None,
            state: Arc::new(RwLock::new(NodeState::default())),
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

        let state = self.state.clone();
        let update_tx = self.update_tx.clone();

        let update_callback = Arc::new(move |update: VeilidUpdate| {
            // Forward update to channel for async processing
            if let Err(e) = update_tx.try_send(update.clone()) {
                tracing::warn!("Veilid update channel full, dropping update: {}", e);
            }

            // Update internal state synchronously
            match &update {
                VeilidUpdate::Network(network) => {
                    let mut st = state.write();
                    st.peer_count = network.peers.len();
                    st.node_ids = network
                        .node_ids
                        .iter()
                        .map(std::string::ToString::to_string)
                        .collect();
                    let peer_count = st.peer_count;
                    let node_ids = st.node_ids.clone();
                    drop(st);
                    debug!(
                        "Network update: {} peers, node_ids: {:?}",
                        peer_count, node_ids
                    );
                }
                VeilidUpdate::Attachment(attachment) => {
                    let median_latency_ms = attachment.median_latency.map(|d| d.as_u64() / 1000);
                    let mut s = state.write();
                    s.is_attached = attachment.state.is_attached();
                    s.attachment_state = attachment.state;
                    s.reliable_peer_count = attachment.reliable_peer_count.as_u64();
                    s.estimated_network_size = attachment.estimated_network_size.as_u64();
                    s.median_latency_ms = median_latency_ms;
                    drop(s);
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
        });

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

    pub async fn detach(&self) -> MarketResult<()> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| MarketError::InvalidState("Veilid node not started".into()))?;
        // Since Veilid 0.5.8, detach() on an already-detached node fails with
        // "Not attached"; treat detaching as idempotent.
        if api.get_state().await?.attachment.state.is_detached() {
            debug!("Already detached from Veilid network");
            return Ok(());
        }
        debug!("Detaching from Veilid network...");
        api.detach().await?;
        debug!("Detached from network");
        Ok(())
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
        self.state.read().clone()
    }

    pub const fn take_update_receiver(&mut self) -> Option<mpsc::Receiver<VeilidUpdate>> {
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

impl Drop for VeilidNode {
    fn drop(&mut self) {
        if self.api.is_some() {
            error!("VeilidNode dropped without calling shutdown()! This may cause resource leaks.");
        }
    }
}
