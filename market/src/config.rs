//! Configuration constants for the marketplace application.
//!
//! This module centralizes magic numbers and configuration values
//! to improve maintainability and enable easier tuning.

/// Number of DHT subkeys per record.
/// - Subkey 0: Primary data (listing)
/// - Subkey 1: Bid announcement registry (G-Set CRDT, seller-owned)
/// - Subkey 2: Sealed content key for the verified winner (seller-owned)
pub const DHT_SUBKEY_COUNT: u16 = 3;

/// Subkey indices for listing DHT records.
pub mod subkeys {
    /// Primary listing data.
    pub const LISTING: u32 = 0;
    /// Bid announcement registry (state-based G-Set, merged at read time).
    pub const BID_ANNOUNCEMENTS: u32 = 1;
    /// Signed `DecryptionHashTransfer` carrying the HPKE-sealed content key
    /// (written by the seller after verifying the winner; see `key_delivery`).
    pub const SEALED_CONTENT_KEY: u32 = 2;
}

/// Subkey indices for bid DHT records.
pub mod bid_subkeys {
    /// Primary bid data (BidRecord).
    pub const BID_DATA: u32 = 0;
    /// MPC route blob for DHT-backed route exchange fallback.
    pub const MPC_ROUTE: u32 = 1;
}

/// Default network key for shared-keypair registry derivation.
pub const DEFAULT_NETWORK_KEY: &str = "development-network-2025";

/// Environment variable to override the network key.
pub const VEILID_NETWORK_KEY_ENV: &str = "VEILID_NETWORK_KEY";

/// Return the network key used for shared-keypair derivation.
pub fn network_key() -> String {
    std::env::var(VEILID_NETWORK_KEY_ENV).unwrap_or_else(|_| DEFAULT_NETWORK_KEY.to_string())
}

/// Default MP-SPDZ directory path.
pub const DEFAULT_MP_SPDZ_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../MP-SPDZ");

/// Environment variable for MP-SPDZ directory override.
pub const MP_SPDZ_DIR_ENV: &str = "MP_SPDZ_DIR";

/// Return the current Unix timestamp in seconds.
///
/// This is a convenience wrapper that avoids the boilerplate of
/// `SystemTimeProvider::new().now_unix()` in production code paths.
/// For testable code, prefer accepting a `TimeProvider` parameter instead.
pub fn now_unix() -> u64 {
    #[allow(clippy::expect_used)]
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("System clock is before Unix epoch")
        .as_secs()
}

/// Default node offset for devnet deployments.
/// Determines port (5150 + offset) and IP (1.2.3.1 + offset).
/// Must be >= 20 to avoid colliding with devnet nodes (offsets 0-19).
pub const DEFAULT_NODE_OFFSET: u16 = 20;

/// Default bootstrap nodes for devnet.
pub const DEFAULT_BOOTSTRAP_NODES: &[&str] = &["udp://1.2.3.1:5150"];

/// Environment variable to override bootstrap node addresses (comma-separated).
pub const VEILID_BOOTSTRAP_ENV: &str = "VEILID_BOOTSTRAP";

/// Environment variable to override the listen address (e.g., "0.0.0.0").
/// When set, the market node listens on this address instead of 127.0.0.1.
pub const VEILID_LISTEN_ADDR_ENV: &str = "VEILID_LISTEN_ADDR";

/// Environment variable to override the public address advertised to peers.
/// Format: "ip:port" (e.g., "100.64.0.1:5180"). When unset, computed from offset.
pub const VEILID_PUBLIC_ADDRESS_ENV: &str = "VEILID_PUBLIC_ADDRESS";

/// Slow-AppCall-handler warning threshold (receipt to reply).
///
/// Peers performing nested app_calls block on our reply, so a slow handler
/// shows up remotely as an apparent network timeout.
pub const APP_CALL_SLOW_HANDLER_WARN_MS: u64 = 1_000;

/// Default MPC protocol binary name.
///
/// MASCOT: dishonest majority, malicious security, N >= 2 parties.
/// Override via `MPC_PROTOCOL` env var for alternative protocols.
pub const DEFAULT_MPC_PROTOCOL: &str = "mascot-party.x";

/// Largest bid / reserve price the MPC auction compares correctly (2^15 - 1).
///
/// Tied to `program.set_bit_length(16)` in MP-SPDZ
/// `Programs/Source/auction_n.mpc`: MP-SPDZ secret comparisons are only
/// correct for signed 16-bit inputs, so any value >= 2^15 can silently produce
/// the wrong winner. Change this together with that bit length.
pub const MAX_BID: u64 = (1 << 15) - 1;

// --- Veilid node ---

/// Connection-table capacity for market nodes (`network.max_connections`).
///
/// veilid-core's library default is 32, but veilid-server ships 256 and a
/// market node is a full node: it relays for other nodes' safety/private
/// routes and talks to every route hop of every MPC peer. On a 40-node
/// devnet each node holds ~42 TCP peers, so at 32 the table is permanently
/// full and Veilid LRU-evicts live connections. Veilid binds outbound TCP to
/// its listen port, so the evicted pair reconnects on the same 4-tuple and
/// the connect sits in SYN-SENT for 1/3/7 s (SYN retransmit backoff); route
/// hops forwarding to the node give up after the 5 s connection timeout and
/// the routed `app_call` is lost, costing the sender a full 5 s RPC timeout.
/// Matching veilid-server's default removes the eviction churn.
pub const VEILID_MAX_CONNECTIONS: u32 = 256;

// --- MPC Orchestrator ---

/// Delay before first route collection check (allows late parties to publish).
pub const MPC_ROUTE_ANNOUNCE_DELAY_SECS: u64 = 1;

/// Maximum wait for all parties to publish MPC routes.
pub const MPC_ROUTE_COLLECTION_TIMEOUT_SECS: u64 = 45;

/// Maximum wait for all parties to signal `MpcReady`.
pub const MPC_READINESS_BARRIER_TIMEOUT_SECS: u64 = 120;

/// Pause after barrier passes to let slower parties also pass.
pub const MPC_POST_BARRIER_SETTLE_SECS: u64 = 2;

/// Poll interval inside the readiness barrier loop.
pub const MPC_BARRIER_POLL_SECS: u64 = 1;

/// Safety-net interval for re-reading peers' route subkeys from the DHT.
///
/// Route discovery is driven by DHT watches; this
/// poll only covers notifications that never arrive (watch not installed,
/// lost update).
pub const MPC_ROUTE_SAFETY_POLL_SECS: u64 = 10;

/// Per-round timeout for MPC tunnel SYN/ACK (Ping round-trip).
/// If a round fails, routes are restored and the next round begins.
pub const MPC_SYN_ACK_ROUND_SECS: u64 = 5;

/// Maximum SYN/ACK rounds before failing (5s × 6 = 30s total).
pub const MPC_SYN_ACK_MAX_ROUNDS: u32 = 6;

/// Post-accept delay while holding the local connect mutex (ms).
pub const MPC_POST_ACCEPT_DELAY_MS: u64 = 20;

/// Interval for MPC data flow progress logging.
pub const MPC_PROGRESS_LOG_INTERVAL_SECS: u64 = 30;

/// Retry interval for local MP-SPDZ TCP connect on Open.
pub const MPC_ACCEPT_RETRY_SECS: u64 = 1;

/// Environment variable to override the MPC private-route hop count.
pub const MPC_ROUTE_HOP_COUNT_ENV: &str = "MPC_ROUTE_HOP_COUNT";

/// Default MPC private-route hop count.
pub const DEFAULT_MPC_ROUTE_HOP_COUNT: usize = 1;

/// Return the configured MPC route hop count, clamped to Veilid's valid
/// range of 1..=2. Reads `MPC_ROUTE_HOP_COUNT`, falling back to
/// `DEFAULT_MPC_ROUTE_HOP_COUNT` when unset or invalid.
pub fn mpc_route_hop_count() -> usize {
    match std::env::var(MPC_ROUTE_HOP_COUNT_ENV) {
        Ok(s) => match s.parse::<usize>() {
            Ok(v) => v.clamp(1, 2),
            Err(e) => {
                warn!(
                    "{}='{}' is not a valid usize ({}), using default {}",
                    MPC_ROUTE_HOP_COUNT_ENV, s, e, DEFAULT_MPC_ROUTE_HOP_COUNT
                );
                DEFAULT_MPC_ROUTE_HOP_COUNT
            }
        },
        Err(_) => DEFAULT_MPC_ROUTE_HOP_COUNT,
    }
}

// --- MPC Execution ---

/// Timeout for reaping a killed MP-SPDZ zombie process.
pub const MPC_ZOMBIE_REAP_TIMEOUT_SECS: u64 = 5;

// --- Auction Coordinator ---

/// Timeout for sending WinnerDecryptionRequest / WinnerBidReveal.
pub const WINNER_REVEAL_TIMEOUT_SECS: u64 = 20;

/// Retry interval when sending challenges / reveals.
pub const WINNER_REVEAL_RETRY_SECS: u64 = 1;

/// Max seller challenges buffered while our own MPC result is pending.
pub const MAX_EARLY_CHALLENGES: usize = 64;

/// Monitoring loop poll interval (seconds).
pub const MONITOR_POLL_INTERVAL_SECS: u64 = 5;

/// Maximum wait for peer route blobs before MPC.
pub const PEER_ROUTE_WAIT_SECS: u64 = 5;

/// How long the stabilization loop polls for new bid announcements
/// after an auction deadline fires.  Covers DHT propagation delay.
pub const BID_DISCOVERY_STABILIZATION_SECS: u64 = 5;

/// How long after a listing's deadline a received bid announcement still counts.
///
/// Bids themselves are refused locally once `now >= auction_end`,
/// but an announcement for a bid placed before the deadline may arrive (or
/// be retried by the bidder's monitor) slightly later; bid discovery keeps
/// picking those up for one monitor tick plus the stabilisation window.
pub const BID_ANNOUNCEMENT_GRACE_SECS: u64 =
    MONITOR_POLL_INTERVAL_SECS + BID_DISCOVERY_STABILIZATION_SECS;

// --- Retry Limits ---

/// Maximum number of times a failed auction (handle_auction_end) will be
/// retried before the listing is unwatched and given up on.
pub const MAX_AUCTION_RETRIES: u32 = 3;

/// Maximum number of times a bid announcement broadcast will be retried
/// before it is silently dropped from the pending queue.
pub const MAX_BID_ANNOUNCE_RETRIES: u32 = 5;

/// Environment variable to override the MPC protocol binary.
pub const MPC_PROTOCOL_ENV: &str = "MPC_PROTOCOL";

use std::path::PathBuf;
use tracing::warn;

/// Centralized configuration for the marketplace application.
///
/// This struct consolidates all runtime configuration parameters,
/// enabling easier testing, deployment flexibility, and reduced
/// coupling to environment variables throughout the codebase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketConfig {
    /// Network key for shared-keypair registry derivation.
    pub network_key: String,
    /// Bootstrap node addresses (e.g., "udp://1.2.3.1:5150").
    pub bootstrap_nodes: Vec<String>,
    /// Path to MP-SPDZ installation directory.
    pub mp_spdz_dir: PathBuf,
    /// Whether to use insecure (unencrypted) protected storage.
    /// Should be `false` in production.
    pub insecure_storage: bool,
    /// Port offset for devnet deployments (base port = 5150).
    pub node_offset: u16,
    /// Maximum seconds to wait for network attachment.
    pub max_attachment_wait_secs: u64,
    /// Override listen address for Veilid protocol sockets (e.g., "0.0.0.0" for tailnet).
    /// When `None`, devnet defaults to `127.0.0.1`.
    pub listen_addr: Option<String>,
    /// Override public address advertised to peers (e.g., "100.64.0.1:5180").
    /// When `None`, devnet computes from offset (`1.2.3.X:port`).
    pub public_addr: Option<String>,
}

impl MarketConfig {
    /// Construct configuration from environment variables with sensible defaults.
    ///
    /// Environment variables:
    /// - `VEILID_NETWORK_KEY`: Network key (default: "development-network-2025")
    /// - `MP_SPDZ_DIR`: MP-SPDZ directory path
    /// - `VEILID_NODE_OFFSET`: Port offset for devnet (default: 20)
    /// - `VEILID_INSECURE_STORAGE`: Set to "true" to enable (default: false)
    ///
    /// All timeout values use hardcoded defaults unless explicitly overridden
    /// via `with_*` builder methods.
    #[must_use]
    pub fn from_env() -> Self {
        let network_key = network_key();

        let mp_spdz_dir = std::env::var(MP_SPDZ_DIR_ENV)
            .unwrap_or_else(|_| DEFAULT_MP_SPDZ_DIR.to_string())
            .into();

        let node_offset = match std::env::var("VEILID_NODE_OFFSET") {
            Ok(s) => match s.parse::<u16>() {
                Ok(v) => {
                    if v > 6000 {
                        warn!(
                            "VEILID_NODE_OFFSET={} exceeds max 6000, using default {}",
                            v, DEFAULT_NODE_OFFSET
                        );
                        DEFAULT_NODE_OFFSET
                    } else {
                        v
                    }
                }
                Err(e) => {
                    warn!(
                        "VEILID_NODE_OFFSET='{}' is not a valid u16 ({}), using default {}",
                        s, e, DEFAULT_NODE_OFFSET
                    );
                    DEFAULT_NODE_OFFSET
                }
            },
            Err(_) => DEFAULT_NODE_OFFSET,
        };

        let insecure_storage =
            std::env::var("VEILID_INSECURE_STORAGE").is_ok_and(|v| v.eq_ignore_ascii_case("true"));

        let bootstrap_nodes = std::env::var(VEILID_BOOTSTRAP_ENV)
            .ok()
            .filter(|s| !s.is_empty())
            .map_or_else(
                || {
                    DEFAULT_BOOTSTRAP_NODES
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect()
                },
                |s| s.split(',').map(|t| t.trim().to_string()).collect(),
            );

        let listen_addr = std::env::var(VEILID_LISTEN_ADDR_ENV)
            .ok()
            .filter(|s| !s.is_empty());

        let public_addr = std::env::var(VEILID_PUBLIC_ADDRESS_ENV)
            .ok()
            .filter(|s| !s.is_empty());

        Self {
            network_key,
            bootstrap_nodes,
            mp_spdz_dir,
            insecure_storage,
            node_offset,
            max_attachment_wait_secs: 180,
            listen_addr,
            public_addr,
        }
    }
}

impl Default for MarketConfig {
    /// Default configuration matches current hardcoded values for devnet.
    fn default() -> Self {
        Self {
            network_key: DEFAULT_NETWORK_KEY.to_string(),
            bootstrap_nodes: DEFAULT_BOOTSTRAP_NODES
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            mp_spdz_dir: DEFAULT_MP_SPDZ_DIR.into(),
            insecure_storage: false,
            node_offset: DEFAULT_NODE_OFFSET,
            max_attachment_wait_secs: 180,
            listen_addr: None,
            public_addr: None,
        }
    }
}

/// Env var: set to `1`/`true` to keep this node's Veilid identity (and so its
/// node ID and market signing key) across restarts. Off by default so E2E
/// runs get fresh identities.
pub const PERSIST_IDENTITY_ENV: &str = "MARKET_PERSIST_IDENTITY";

/// File in the node's data dir holding its persistent 32-byte Ed25519 seed (mode 0600).
pub const IDENTITY_SEED_FILE: &str = "node_identity.key";

/// Whether `MARKET_PERSIST_IDENTITY` asks for a persistent node identity.
#[must_use]
pub fn persist_identity_enabled() -> bool {
    std::env::var(PERSIST_IDENTITY_ENV).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// Serializes tests that mutate the `VEILID_NETWORK_KEY` env var
    /// to avoid race conditions from parallel test execution.
    static ENV_MUTEX: Mutex<()> = Mutex::new(());

    #[test]
    fn test_network_key_default() {
        let _guard = ENV_MUTEX.lock().unwrap();
        std::env::remove_var(VEILID_NETWORK_KEY_ENV);

        let key = network_key();
        assert_eq!(key, DEFAULT_NETWORK_KEY);
    }

    #[test]
    fn test_network_key_from_env() {
        let _guard = ENV_MUTEX.lock().unwrap();
        std::env::set_var(VEILID_NETWORK_KEY_ENV, "custom-network");

        let key = network_key();
        assert_eq!(key, "custom-network");

        // Clean up
        std::env::remove_var(VEILID_NETWORK_KEY_ENV);
    }

    #[test]
    fn test_market_config_from_env_defaults() {
        let _guard = ENV_MUTEX.lock().unwrap();
        std::env::remove_var(VEILID_NETWORK_KEY_ENV);
        std::env::remove_var(MP_SPDZ_DIR_ENV);
        std::env::remove_var("VEILID_NODE_OFFSET");
        std::env::remove_var("VEILID_INSECURE_STORAGE");
        std::env::remove_var(VEILID_BOOTSTRAP_ENV);
        std::env::remove_var(VEILID_LISTEN_ADDR_ENV);
        std::env::remove_var(VEILID_PUBLIC_ADDRESS_ENV);

        let config = MarketConfig::from_env();
        assert_eq!(config.network_key, DEFAULT_NETWORK_KEY);
        assert_eq!(config.node_offset, DEFAULT_NODE_OFFSET);
        assert!(!config.insecure_storage);
        assert!(config.listen_addr.is_none());
        assert!(config.public_addr.is_none());
    }

    #[test]
    fn test_market_config_from_env_override() {
        let _guard = ENV_MUTEX.lock().unwrap();
        std::env::set_var(VEILID_NETWORK_KEY_ENV, "test-network");
        std::env::set_var(MP_SPDZ_DIR_ENV, "/custom/path");
        std::env::set_var("VEILID_NODE_OFFSET", "15");
        std::env::set_var("VEILID_INSECURE_STORAGE", "true");
        std::env::set_var(
            VEILID_BOOTSTRAP_ENV,
            "udp://10.0.0.1:5160,udp://10.0.0.2:5160",
        );
        std::env::set_var(VEILID_LISTEN_ADDR_ENV, "0.0.0.0");
        std::env::set_var(VEILID_PUBLIC_ADDRESS_ENV, "100.64.0.1:5180");

        let config = MarketConfig::from_env();
        assert_eq!(config.network_key, "test-network");
        assert_eq!(config.mp_spdz_dir.to_str().unwrap(), "/custom/path");
        assert_eq!(config.node_offset, 15);
        assert!(config.insecure_storage);
        assert_eq!(
            config.bootstrap_nodes,
            vec!["udp://10.0.0.1:5160", "udp://10.0.0.2:5160"]
        );
        assert_eq!(config.listen_addr.as_deref(), Some("0.0.0.0"));
        assert_eq!(config.public_addr.as_deref(), Some("100.64.0.1:5180"));

        // Clean up
        std::env::remove_var(VEILID_NETWORK_KEY_ENV);
        std::env::remove_var(MP_SPDZ_DIR_ENV);
        std::env::remove_var("VEILID_NODE_OFFSET");
        std::env::remove_var("VEILID_INSECURE_STORAGE");
        std::env::remove_var(VEILID_BOOTSTRAP_ENV);
        std::env::remove_var(VEILID_LISTEN_ADDR_ENV);
        std::env::remove_var(VEILID_PUBLIC_ADDRESS_ENV);
    }

    #[test]
    fn test_market_config_insecure_storage_case_insensitive() {
        let _guard = ENV_MUTEX.lock().unwrap();

        for value in ["true", "TRUE", "True", "TrUe"] {
            std::env::set_var("VEILID_INSECURE_STORAGE", value);
            let config = MarketConfig::from_env();
            assert!(config.insecure_storage, "Failed for value: {value}");
        }

        for value in ["false", "FALSE", "0", "no", ""] {
            std::env::set_var("VEILID_INSECURE_STORAGE", value);
            let config = MarketConfig::from_env();
            assert!(!config.insecure_storage, "Failed for value: {value}");
        }

        std::env::remove_var("VEILID_INSECURE_STORAGE");
    }

    #[test]
    fn test_mpc_route_hop_count_default() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::env::remove_var(MPC_ROUTE_HOP_COUNT_ENV);
        assert_eq!(mpc_route_hop_count(), DEFAULT_MPC_ROUTE_HOP_COUNT);
    }

    #[test]
    fn test_mpc_route_hop_count_from_env_clamped() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        std::env::set_var(MPC_ROUTE_HOP_COUNT_ENV, "2");
        assert_eq!(mpc_route_hop_count(), 2);

        std::env::set_var(MPC_ROUTE_HOP_COUNT_ENV, "0");
        assert_eq!(mpc_route_hop_count(), 1);

        std::env::set_var(MPC_ROUTE_HOP_COUNT_ENV, "5");
        assert_eq!(mpc_route_hop_count(), 2);

        std::env::set_var(MPC_ROUTE_HOP_COUNT_ENV, "not-a-number");
        assert_eq!(mpc_route_hop_count(), DEFAULT_MPC_ROUTE_HOP_COUNT);

        std::env::remove_var(MPC_ROUTE_HOP_COUNT_ENV);
    }
}
