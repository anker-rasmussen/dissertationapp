//! TCP tunnel proxy: bridges MP-SPDZ localhost TCP connections over Veilid `app_call` routes.
//!
//! Each party runs a local TCP listener that MP-SPDZ connects to. Outgoing data is chunked,
//! signed, and sent via pipelined `app_call` (depth 8) to the remote party's private route.
//! Incoming data is reorder-buffered per stream to handle out-of-order delivery. Supports
//! mid-execution route updates (`RouteUpdate`) and pre-MPC SYN/ACK pings.

mod incoming;
mod outgoing;
mod reorder;
mod stats;

use bincode::Options;
use ed25519_dalek::SigningKey;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, trace, warn, Instrument};
use veilid_core::{PublicKey, RouteId, Target, VeilidAPI};

use super::routing::{Backoff, RoutingContexts};

use reorder::{InboundChunk, Reorder, ReorderBuffer};
use stats::{micros, TunnelStats, SLOW_THRESHOLD, TARGET};

/// Maximum entries in the traffic ring buffer.
const TRAFFIC_LOG_CAP: usize = 100;

/// Direction of a captured MPC traffic chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrafficDir {
    /// Local TCP → Veilid (outgoing to peer)
    Sent,
    /// Veilid → local TCP (incoming from peer)
    Recv,
}

/// One captured traffic chunk for the hex display.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrafficEntry {
    pub dir: TrafficDir,
    pub party_id: usize,
    pub byte_count: usize,
    pub preview: [u8; 32],
    pub preview_len: usize,
    pub timestamp_ms: u64,
}

use super::bid_announcement::SignedEnvelope;
use crate::error::{MarketError, MarketResult};

/// Calculate the base port for a given node offset.
/// Formula: `5000 + (node_offset * 24)`
///
/// Each node gets a 24-port window to support up to 20-party auctions
/// without colliding with adjacent nodes' port ranges.
///
/// # Panics
/// Panics if `node_offset > 2500` (would overflow valid port range).
pub(crate) const fn base_port_for_offset(node_offset: u16) -> u16 {
    assert!(node_offset <= 2500, "node_offset too large for port range");
    5000 + (node_offset * 24)
}

/// Calculate the port for a specific party relative to a base port.
/// Formula: `base_port + party_id`
#[allow(clippy::cast_possible_truncation)] // party count fits in u16
pub(super) const fn party_port(base_port: u16, party_id: usize) -> u16 {
    base_port + party_id as u16
}

/// Envelope wrapping serialized [`MpcMessage`] bytes with a session
/// identifier so concurrent auctions can be routed to the correct
/// tunnel proxy.
///
/// `session_id` is the listing key string, which is deterministic and known to
/// all parties in the same auction without extra coordination.
///
/// The coordinator peek-deserializes this to extract `session_id` for
/// routing, then forwards the inner `message` bytes to the matching
/// tunnel proxy which deserializes and processes the `MpcMessage`.
#[derive(Serialize, Deserialize, Debug)]
pub(crate) struct MpcEnvelope {
    pub session_id: String,
    /// Bincode-serialized [`MpcMessage`].
    pub message: Vec<u8>,
}

#[derive(Serialize, Deserialize, Debug)]
pub(super) enum MpcMessage {
    Open {
        source_party_id: usize,
        stream_id: u64,
    },
    Data {
        source_party_id: usize,
        stream_id: u64,
        seq: u64,
        payload: Vec<u8>,
    },
    Close {
        source_party_id: usize,
        stream_id: u64,
    },
    /// SYN/ACK ping: sent before starting MP-SPDZ to confirm that
    /// MPC private routes are alive and delivering messages.
    Ping { source_party_id: usize },
    /// Mid-execution route update: a party's receiving route died and was
    /// recreated.  Peers must re-import the new blob and update their
    /// route table to continue delivering data.
    RouteUpdate {
        source_party_id: usize,
        route_blob: Vec<u8>,
    },
    /// Confirmation that a party passed SYN/ACK.  All parties must exchange
    /// this before any party launches MP-SPDZ, preventing partial starts
    /// when some parties' routes died after SYN/ACK.
    SynAckComplete { source_party_id: usize },
}

/// Manages TCP tunnel proxying between MP-SPDZ parties over Veilid routes
#[derive(Clone)]
pub struct MpcTunnelProxy {
    inner: Arc<MpcTunnelProxyInner>,
}

/// Session key: (party_id, stream_id).
///
/// MP-SPDZ creates multiple TCP connections between each party pair
/// (e.g. "machine" player + "thread0" player in MP-SPDZ).  The stream_id
/// distinguishes these concurrent connections.
pub(super) type SessionKey = (usize, u64);

/// Maximum number of out-of-order messages to buffer before assuming a
/// permanent gap (lost messages from a dead route) and force-flushing.
const MAX_REORDER_BUFFER_GAP: usize = 32;

/// Maximum retries for `app_call` sends before giving up.
const MAX_SEND_RETRIES: u32 = 10;

/// Number of concurrent `app_call` sends allowed per stream direction.
pub(super) const SEND_PIPELINE_DEPTH: u32 = 8;

/// Capacity of each per-session writer task's mpsc channel.  Bounded so a
/// stalled local TCP write applies backpressure to that session only,
/// instead of blocking the global `sessions` lock for every stream.
pub(super) const SESSION_WRITER_CHANNEL_CAP: usize = 256;

pub(super) struct MpcTunnelProxyInner {
    pub(super) api: VeilidAPI,
    /// Shared routing contexts; the data path uses [`RoutingContexts::mpc`].
    pub(super) routing: RoutingContexts,
    pub(super) party_id: usize,
    /// Session identifier (listing key string) for MPC envelope tagging.
    pub(super) session_id: String,
    /// Imported remote private route handles per party.
    pub(super) party_routes: Mutex<HashMap<usize, RouteId>>,
    /// Raw route blobs per party, kept for re-import when a route expires.
    pub(super) party_blobs: Arc<Mutex<HashMap<usize, Vec<u8>>>>,
    /// Reverse mapping: signer pubkey bytes → party id.
    pub(super) signer_to_party: HashMap<[u8; 32], usize>,
    /// Signing key for outgoing messages.
    pub(super) signing_key: SigningKey,
    pub(super) base_port: u16,
    /// Active sessions keyed by (party_id, stream_id).
    ///
    /// Each entry is the sending half of a bounded channel drained by a
    /// dedicated writer task that owns the `OwnedWriteHalf` and performs the
    /// blocking `write_all`.  This keeps a slow/stalled local TCP write from
    /// holding the global `sessions` lock and starving every other stream.
    sessions: Mutex<HashMap<SessionKey, mpsc::Sender<InboundChunk>>>,
    /// Buffer for data received before Open message (race condition).
    pending_data: Mutex<HashMap<SessionKey, Vec<InboundChunk>>>,
    /// Per-stream send sequence counters: (target_party, stream_id) → next seq.
    pub(super) send_seqs: Mutex<HashMap<(usize, u64), u64>>,
    /// Per-session receive reorder state.
    recv_state: Mutex<HashMap<SessionKey, ReorderBuffer>>,
    /// Per-session delivery locks; see [`MpcTunnelProxy::lock_session_delivery`].
    pub(super) delivery_locks: Mutex<HashMap<SessionKey, Arc<Mutex<()>>>>,
    /// Monotonically increasing stream ID counter for outgoing connections.
    pub(super) next_stream_id: AtomicU64,
    /// Cancellation token for graceful shutdown of TCP listener tasks.
    pub(super) cancel_token: CancellationToken,
    /// Serializes TCP connections from Open handlers to the local MP-SPDZ server port.
    pub(super) local_connect_mutex: Mutex<()>,
    /// Live route map from the MPC route manager, shared with the coordinator.
    pub(super) live_routes: Option<Arc<Mutex<HashMap<PublicKey, RouteId>>>>,
    /// Live route blob map from the MPC route manager (re-imported by its
    /// dead-remote-route handler); kept in sync on `RouteUpdate`.
    pub(super) live_blobs: Option<Arc<Mutex<HashMap<PublicKey, Vec<u8>>>>>,
    /// Mapping from party_id → PublicKey for looking up live routes.
    pub(super) party_pubkeys: HashMap<usize, PublicKey>,
    /// Parties from which we've received a Ping during SYN/ACK.
    pub(super) syn_ack_received: Mutex<std::collections::HashSet<usize>>,
    /// Notified when a new Ping is received (wakes the SYN/ACK waiter).
    pub(super) syn_ack_notify: Notify,
    /// Parties from which we've received SynAckComplete confirmation.
    pub(super) syn_ack_complete_received: Mutex<std::collections::HashSet<usize>>,
    /// Notified when a SynAckComplete is received.
    pub(super) syn_ack_complete_notify: Notify,
    /// Cumulative bytes sent over Veilid routes (outgoing TCP → Veilid).
    pub(super) bytes_sent: AtomicU64,
    /// Cumulative bytes received from Veilid routes (Veilid → local TCP).
    pub(super) bytes_recv: AtomicU64,
    /// Ring buffer of recent traffic entries for UI hex display.
    pub(super) traffic_log: Mutex<std::collections::VecDeque<TrafficEntry>>,
    /// Count of `app_call`s successfully sent (delivered, ACKed) via `send_reliable`.
    pub(super) app_calls_sent: AtomicU64,
    /// Count of `app_call`s received (top of `process_call`, before dispatch).
    pub(super) app_calls_recv: AtomicU64,
    /// Per-peer chunk telemetry, summarized on [`MpcTunnelProxy::cleanup`].
    stats: Arc<TunnelStats>,
}

/// Telemetry identity of one Data chunk handed to [`MpcTunnelProxy::send_data_chunk`].
#[derive(Debug, Clone, Copy)]
pub(super) struct ChunkMeta {
    pub stream_id: u64,
    pub seq: u64,
    pub bytes: usize,
    /// When the chunk was read off the local MP-SPDZ socket.
    pub enqueued: Instant,
}

/// Configuration for constructing an [`MpcTunnelProxy`].
pub struct MpcTunnelConfig {
    pub api: VeilidAPI,
    /// Routing contexts shared with the orchestrator and route managers.
    pub routing: RoutingContexts,
    pub party_id: usize,
    /// Session identifier (listing key string) that tags every outgoing
    /// [`MpcEnvelope`] so the receiver can route to the correct tunnel.
    pub session_id: String,
    pub party_routes: HashMap<usize, RouteId>,
    pub party_blobs: HashMap<usize, Vec<u8>>,
    pub node_offset: u16,
    /// Offset within the 10-port window to avoid collisions with concurrent
    /// MPC sessions on the same node.
    pub port_slot: u16,
    pub signing_key: SigningKey,
    pub party_signers: HashMap<usize, [u8; 32]>,
    pub live_routes: Option<Arc<Mutex<HashMap<PublicKey, RouteId>>>>,
    pub live_blobs: Option<Arc<Mutex<HashMap<PublicKey, Vec<u8>>>>>,
    pub party_pubkeys: HashMap<usize, PublicKey>,
}

impl MpcTunnelProxy {
    /// Create a new MPC tunnel proxy from the given configuration.
    ///
    /// `config.party_signers` maps party ID → Ed25519 verifying key bytes, used
    /// to authenticate incoming MPC messages (the envelope signer must match
    /// the expected party).
    pub fn new(config: MpcTunnelConfig) -> Self {
        let base_port = base_port_for_offset(config.node_offset) + config.port_slot;

        // Build reverse mapping: signer → party_id
        let signer_to_party: HashMap<[u8; 32], usize> = config
            .party_signers
            .iter()
            .map(|(&pid, &key)| (key, pid))
            .collect();
        let stats = Arc::new(TunnelStats::new(
            signer_to_party
                .values()
                .copied()
                .filter(|&pid| pid != config.party_id),
        ));

        info!(
            "MPC TunnelProxy for Party {} session {}: base port {} (offset {}, slot {}), {} peers, live_routes={}",
            config.party_id, config.session_id, base_port, config.node_offset,
            config.port_slot, signer_to_party.len(), config.live_routes.is_some()
        );

        Self {
            inner: Arc::new(MpcTunnelProxyInner {
                api: config.api,
                routing: config.routing,
                party_id: config.party_id,
                session_id: config.session_id,
                party_routes: Mutex::new(config.party_routes),
                party_blobs: Arc::new(Mutex::new(config.party_blobs)),
                signer_to_party,
                signing_key: config.signing_key,
                base_port,
                sessions: Mutex::new(HashMap::new()),
                pending_data: Mutex::new(HashMap::new()),
                send_seqs: Mutex::new(HashMap::new()),
                recv_state: Mutex::new(HashMap::new()),
                delivery_locks: Mutex::new(HashMap::new()),
                next_stream_id: AtomicU64::new(0),
                cancel_token: CancellationToken::new(),
                local_connect_mutex: Mutex::new(()),
                live_routes: config.live_routes,
                live_blobs: config.live_blobs,
                party_pubkeys: config.party_pubkeys,
                syn_ack_received: Mutex::new(std::collections::HashSet::new()),
                syn_ack_notify: Notify::new(),
                syn_ack_complete_received: Mutex::new(std::collections::HashSet::new()),
                syn_ack_complete_notify: Notify::new(),
                bytes_sent: AtomicU64::new(0),
                bytes_recv: AtomicU64::new(0),
                traffic_log: Mutex::new(std::collections::VecDeque::with_capacity(TRAFFIC_LOG_CAP)),
                app_calls_sent: AtomicU64::new(0),
                app_calls_recv: AtomicU64::new(0),
                stats,
            }),
        }
    }

    /// Start the tunnel proxy: spawn one outgoing TCP listener per peer party.
    pub fn run(&self) -> MarketResult<()> {
        info!("Starting MPC TunnelProxy for Party {}", self.inner.party_id);

        let peer_pids: Vec<usize> = self
            .inner
            .signer_to_party
            .values()
            .filter(|&&pid| pid != self.inner.party_id)
            .copied()
            .collect();

        for pid in peer_pids {
            let listen_port = party_port(self.inner.base_port, pid);
            let proxy = self.clone();
            let cancel_token = self.inner.cancel_token.clone();

            tokio::spawn(async move {
                if let Err(e) = proxy
                    .run_outgoing_proxy(listen_port, pid, cancel_token)
                    .await
                {
                    error!("Proxy for Party {} failed: {}", pid, e);
                }
            });
        }

        Ok(())
    }

    /// SYN/ACK: send Pings to all peers and wait until Pings from all peers arrive,
    /// confirming that MPC private routes are bidirectionally reachable.
    ///
    /// Each round waits `round_timeout` for responses.  If any peers are still
    /// missing, their route blobs are re-imported (route restore) and the next
    /// round begins.  Returns `Err` after `max_rounds` consecutive failures.
    #[allow(clippy::too_many_lines)]
    pub async fn syn_ack(
        &self,
        round_timeout: std::time::Duration,
        max_rounds: u32,
    ) -> MarketResult<()> {
        let my_pid = self.inner.party_id;
        let peers: Vec<usize> = self
            .inner
            .signer_to_party
            .values()
            .filter(|&&pid| pid != my_pid)
            .copied()
            .collect();

        info!(
            "Party {my_pid}: MPC route SYN/ACK to {} peers ({}s × {max_rounds} rounds)",
            peers.len(),
            round_timeout.as_secs(),
        );

        for round in 0..max_rounds {
            // Check which peers haven't responded yet.
            let missing: Vec<usize> = {
                let received = self.inner.syn_ack_received.lock().await;
                peers
                    .iter()
                    .filter(|p| !received.contains(p))
                    .copied()
                    .collect()
            };
            if missing.is_empty() {
                info!(
                    "Party {my_pid}: all {} peers confirmed reachable",
                    peers.len()
                );
                return Ok(());
            }

            // Send Pings only to missing peers.
            let ping = MpcMessage::Ping {
                source_party_id: my_pid,
            };
            if let Ok(data) = self.sign_mpc_message(&ping) {
                for &pid in &missing {
                    let label = format!("Ping P{my_pid}→P{pid}");
                    let _ = self.send_reliable(pid, data.clone(), &label).await;
                }
            }

            // Wait for responses up to round_timeout.
            let round_deadline = tokio::time::Instant::now() + round_timeout;
            loop {
                let all_received = {
                    let received = self.inner.syn_ack_received.lock().await;
                    peers.iter().all(|p| received.contains(p))
                };
                if all_received {
                    info!(
                        "Party {my_pid}: all {} peers confirmed reachable",
                        peers.len()
                    );
                    return Ok(());
                }
                if tokio::time::Instant::now() >= round_deadline {
                    break;
                }
                tokio::select! {
                    () = self.inner.syn_ack_notify.notified() => {}
                    () = tokio::time::sleep_until(round_deadline) => { break; }
                }
            }

            // Round failed; restore routes for non-responsive peers.
            let still_missing: Vec<usize> = {
                let received = self.inner.syn_ack_received.lock().await;
                peers
                    .iter()
                    .filter(|p| !received.contains(p))
                    .copied()
                    .collect()
            };
            warn!(
                "Party {my_pid}: SYN/ACK round {round} failed, missing {still_missing:?} - restoring routes",
            );
            for &pid in &still_missing {
                let blob = self.inner.party_blobs.lock().await.get(&pid).cloned();
                if let Some(blob) = blob {
                    match crate::veilid::peer_routes::import_peer_route(&self.inner.api, blob) {
                        Ok(new_route) => {
                            self.inner.party_routes.lock().await.insert(pid, new_route);
                            debug!("Party {my_pid}: restored route for Party {pid}");
                        }
                        Err(e) => {
                            warn!("Party {my_pid}: failed to restore route for Party {pid}: {e}");
                        }
                    }
                }
            }
        }

        let final_missing: Vec<usize> = {
            let received = self.inner.syn_ack_received.lock().await;
            peers
                .iter()
                .filter(|p| !received.contains(p))
                .copied()
                .collect()
        };
        Err(MarketError::Network(format!(
            "SYN/ACK failed after {max_rounds} rounds: peers {final_missing:?} unreachable",
        )))
    }

    /// Phase 2 barrier: after SYN/ACK passes locally, broadcast `SynAckComplete`
    /// and wait for all peers to confirm.  Prevents partial MP-SPDZ starts
    /// when some parties' routes die between SYN/ACK and MPC launch.
    pub async fn confirm_all_ready(&self, timeout: std::time::Duration) -> MarketResult<()> {
        let my_pid = self.inner.party_id;
        let peers: Vec<usize> = self
            .inner
            .signer_to_party
            .values()
            .filter(|&&pid| pid != my_pid)
            .copied()
            .collect();

        info!(
            "Party {my_pid}: broadcasting SynAckComplete to {} peers",
            peers.len()
        );

        let msg = MpcMessage::SynAckComplete {
            source_party_id: my_pid,
        };
        if let Ok(data) = self.sign_mpc_message(&msg) {
            for &pid in &peers {
                let label = format!("SynAckComplete P{my_pid}→P{pid}");
                let _ = self.send_reliable(pid, data.clone(), &label).await;
            }
        }

        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let all_received = {
                let received = self.inner.syn_ack_complete_received.lock().await;
                peers.iter().all(|p| received.contains(p))
            };
            if all_received {
                info!("Party {my_pid}: all peers confirmed SynAckComplete - launching MPC");
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                let missing: Vec<usize> = {
                    let received = self.inner.syn_ack_complete_received.lock().await;
                    peers
                        .iter()
                        .filter(|p| !received.contains(p))
                        .copied()
                        .collect()
                };
                return Err(MarketError::Network(format!(
                    "SynAckComplete timed out after {}s: peers {missing:?} did not confirm",
                    timeout.as_secs(),
                )));
            }
            tokio::select! {
                () = self.inner.syn_ack_complete_notify.notified() => {}
                () = tokio::time::sleep_until(deadline) => {}
            }
        }
    }

    /// Serialize an MPC message, wrap it in an [`MpcEnvelope`] tagged with
    /// this tunnel's session ID, and sign the result.
    pub(super) fn sign_mpc_message(&self, msg: &MpcMessage) -> MarketResult<Vec<u8>> {
        let t = std::time::Instant::now();
        let msg_bytes = bincode::options()
            .with_limit(super::bid_announcement::MAX_BINCODE_SIZE)
            .serialize(msg)
            .map_err(|e| {
                MarketError::Serialization(format!("Failed to serialize MPC message: {e}"))
            })?;
        let mpc_envelope = MpcEnvelope {
            session_id: self.inner.session_id.clone(),
            message: msg_bytes,
        };
        let payload = bincode::options()
            .with_limit(super::bid_announcement::MAX_BINCODE_SIZE)
            .serialize(&mpc_envelope)
            .map_err(|e| {
                MarketError::Serialization(format!("Failed to serialize MPC envelope: {e}"))
            })?;
        let envelope = SignedEnvelope::sign(payload, &self.inner.signing_key);
        let result = envelope.to_bytes();
        debug!("sign_mpc_message: {:?}", t.elapsed());
        result
    }

    /// Cleanup resources: signal shutdown and clear active sessions.
    pub fn cleanup(&self) {
        self.inner
            .stats
            .emit_summary(&self.inner.session_id, self.inner.party_id);
        info!(
            "Cleaning up MPC tunnel proxy for Party {}",
            self.inner.party_id
        );
        self.inner.cancel_token.cancel();
        // Called from a synchronous Drop guard, so try the locks first.  If
        // an in-flight handler holds one, finish the job asynchronously
        // instead of silently leaving session writers (and their TCP
        // halves) alive.
        let mut all_cleared = true;
        if let Ok(mut sessions) = self.inner.sessions.try_lock() {
            sessions.clear();
        } else {
            all_cleared = false;
        }
        if let Ok(mut pending) = self.inner.pending_data.try_lock() {
            pending.clear();
        } else {
            all_cleared = false;
        }
        if let Ok(mut recv_state) = self.inner.recv_state.try_lock() {
            recv_state.clear();
        } else {
            all_cleared = false;
        }
        if let Ok(mut delivery_locks) = self.inner.delivery_locks.try_lock() {
            delivery_locks.clear();
        } else {
            all_cleared = false;
        }
        if let Ok(mut send_seqs) = self.inner.send_seqs.try_lock() {
            send_seqs.clear();
        } else {
            all_cleared = false;
        }
        if all_cleared {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            warn!(
                "MPC tunnel cleanup for Party {}: state lock busy, finishing asynchronously",
                self.inner.party_id
            );
            let proxy = self.clone();
            handle.spawn(async move {
                proxy.inner.sessions.lock().await.clear();
                proxy.inner.pending_data.lock().await.clear();
                proxy.inner.recv_state.lock().await.clear();
                proxy.inner.send_seqs.lock().await.clear();
                proxy.inner.delivery_locks.lock().await.clear();
            });
        } else {
            error!(
                "MPC tunnel cleanup for Party {}: state lock busy and no runtime - sessions NOT cleared",
                self.inner.party_id
            );
        }
    }

    /// Get a snapshot of the traffic ring buffer for the UI hex display.
    pub async fn traffic_log_snapshot(&self) -> Vec<TrafficEntry> {
        self.inner
            .traffic_log
            .lock()
            .await
            .iter()
            .cloned()
            .collect()
    }

    /// Push a traffic entry into the ring buffer.
    pub(super) async fn log_traffic(
        &self,
        dir: TrafficDir,
        party_id: usize,
        data: &[u8],
        byte_count: usize,
    ) {
        let mut preview = [0u8; 32];
        let copy_len = byte_count.min(32);
        preview[..copy_len].copy_from_slice(&data[..copy_len]);
        #[allow(clippy::cast_possible_truncation)]
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let mut log = self.inner.traffic_log.lock().await;
        if log.len() >= TRAFFIC_LOG_CAP {
            log.pop_front();
        }
        log.push_back(TrafficEntry {
            dir,
            party_id,
            byte_count,
            preview,
            preview_len: copy_len,
            timestamp_ms: ts,
        });
    }

    /// Get cumulative (bytes_sent, bytes_recv) for this tunnel proxy.
    pub fn traffic_bytes(&self) -> (u64, u64) {
        (
            self.inner
                .bytes_sent
                .load(std::sync::atomic::Ordering::Relaxed),
            self.inner
                .bytes_recv
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// Get cumulative (`app_calls_sent`, `app_calls_recv`) for this tunnel proxy.
    pub fn app_call_counts(&self) -> (u64, u64) {
        (
            self.inner
                .app_calls_sent
                .load(std::sync::atomic::Ordering::Relaxed),
            self.inner
                .app_calls_recv
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// Spawn a per-session writer task that owns `wr` and drains a bounded
    /// mpsc channel, performing the (potentially slow/blocking) `write_all`
    /// outside of the global `sessions` lock.  Returns the sending half to
    /// be stored in `sessions`.
    ///
    /// On a TCP write error the task logs and exits.  Dropping the returned
    /// sender (e.g. when a session is removed from `sessions` on Close or
    /// cleanup) closes the channel; the task drains whatever is already
    /// queued and then exits once `recv()` returns `None`.
    fn spawn_session_writer(
        &self,
        session_key: SessionKey,
        mut wr: tokio::net::tcp::OwnedWriteHalf,
    ) -> mpsc::Sender<InboundChunk> {
        let (tx, mut rx) = mpsc::channel::<InboundChunk>(SESSION_WRITER_CHANNEL_CAP);
        let stats = Arc::clone(&self.inner.stats);
        tokio::spawn(async move {
            let (peer, stream) = session_key;
            while let Some(chunk) = rx.recv().await {
                let write_start = Instant::now();
                if let Err(e) = wr.write_all(&chunk.payload).await {
                    error!(
                        "Session writer ({}, {}): TCP write error: {} - stopping",
                        peer, stream, e
                    );
                    break;
                }
                let delivered = chunk.arrived.elapsed();
                if let Some(s) = stats.peer(peer) {
                    s.record_delivered(delivered);
                }
                trace!(
                    target: TARGET,
                    peer,
                    stream,
                    seq = chunk.seq,
                    bytes = chunk.payload.len(),
                    queued_us = micros(write_start.saturating_duration_since(chunk.arrived)),
                    write_us = micros(write_start.elapsed()),
                    deliver_us = micros(delivered),
                    "chunk written"
                );
            }
            debug!(
                "Session writer ({}, {}) exiting (channel closed)",
                peer, stream
            );
        });
        tx
    }

    /// Serialize everything between "is this session open / which payloads are
    /// now in order" and "they are on the session's writer channel".
    ///
    /// AppCalls are processed concurrently (the update dispatcher spawns each
    /// one), so without this two Data messages for one stream could pass
    /// through the reorder buffer in order (seq n, then n+1) yet reach the
    /// writer channel in the opposite order, because the reorder lock is
    /// released before the enqueue awaits. The MP-SPDZ byte stream is then
    /// silently permuted: MASCOT with 5+ parties aborted in triple-generation
    /// MAC checks ("SECURITY BUG: insufficient checking", SIGABRT on every
    /// party). It also closes the window where a Data message saw no session,
    /// the Open handler then inserted the session and flushed the (still
    /// empty) pending buffer, and the Data message buffered into a pending
    /// list that nothing would ever flush.
    pub(super) async fn lock_session_delivery(
        &self,
        session_key: SessionKey,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = Arc::clone(
            self.inner
                .delivery_locks
                .lock()
                .await
                .entry(session_key)
                .or_default(),
        );
        lock.lock_owned().await
    }

    /// Enqueue reorder-ready chunks onto the session's writer channel.
    ///
    /// `bytes_recv` accounting and the traffic log are updated here, at
    /// enqueue time, so the semantics match the previous synchronous-write
    /// behaviour.  The actual TCP write happens asynchronously in the
    /// per-session writer task, so this never blocks on a slow/stalled
    /// local TCP write — only the sending session's channel can apply
    /// backpressure, not the global `sessions` lock.
    async fn enqueue_ordered_payloads(
        &self,
        session_key: SessionKey,
        source_party_id: usize,
        chunks: Vec<InboundChunk>,
    ) {
        if chunks.is_empty() {
            return;
        }
        let sender = {
            let sessions = self.inner.sessions.lock().await;
            sessions.get(&session_key).cloned()
        };
        let Some(sender) = sender else {
            warn!(
                "Enqueue: no writer for session ({}, {}), dropping {} payload(s)",
                session_key.0,
                session_key.1,
                chunks.len()
            );
            return;
        };
        for chunk in chunks {
            let len = chunk.payload.len();
            self.inner
                .bytes_recv
                .fetch_add(len as u64, Ordering::Relaxed);
            self.log_traffic(TrafficDir::Recv, source_party_id, &chunk.payload, len)
                .await;
            if sender.send(chunk).await.is_err() {
                warn!(
                    "Enqueue: session ({}, {}) writer task no longer running, dropping remaining payload(s)",
                    session_key.0, session_key.1
                );
                break;
            }
        }
    }

    /// Record that a Data chunk for `target_pid` was read off local TCP at
    /// `at`: feeds the per-peer send-idle tracking.
    pub(super) fn note_chunk_enqueued(&self, target_pid: usize, chunk: &ChunkMeta) {
        let Some(peer) = self.inner.stats.peer(target_pid) else {
            return;
        };
        let idle = peer.record_enqueue(self.inner.stats.offset_us(chunk.enqueued));
        trace!(
            target: TARGET,
            peer = target_pid,
            stream = chunk.stream_id,
            seq = chunk.seq,
            bytes = chunk.bytes,
            idle_us = idle.map(micros),
            "chunk enqueued"
        );
        if let Some(idle) = idle.filter(|d| *d >= SLOW_THRESHOLD) {
            debug!(
                target: TARGET,
                peer = target_pid,
                stream = chunk.stream_id,
                seq = chunk.seq,
                idle_ms = micros(idle) / 1000,
                "send idle gap"
            );
        }
    }

    /// Send a control message to a peer using `app_call` (request/response)
    /// for confirmed delivery.  Retries with exponential backoff on failure.
    ///
    /// Returns `Ok(())` on confirmed delivery, or `Err(MarketError::Network(…))`
    /// after all retries are exhausted.
    pub(super) async fn send_reliable(
        &self,
        target_pid: usize,
        data: Vec<u8>,
        label: &str,
    ) -> Result<(), MarketError> {
        self.send_with_retries(target_pid, data, label, None).await
    }

    /// Send a control message exactly once, best-effort: no retries, no route
    /// re-import, no failure/slow-call telemetry at WARN level.
    ///
    /// For messages whose loss is harmless (e.g. post-MPC `Close`, where the
    /// peer may already have finished and released its route).  A single
    /// `app_call` is made, bounded by Veilid's own app_call timeout; any
    /// failure is logged at debug and returned to the caller, who is expected
    /// to ignore it.
    pub(super) async fn send_best_effort(&self, target_pid: usize, data: Vec<u8>, label: &str) {
        let Ok(ctx) = self.inner.routing.mpc() else {
            debug!("{label}: no routing context, skipping (best-effort)");
            return;
        };
        let Some(route) = self.get_party_route(target_pid).await else {
            debug!("{label}: no route for Party {target_pid}, skipping (best-effort)");
            return;
        };
        let start = Instant::now();
        match ctx.app_call(Target::RouteId(route), data).await {
            Ok(reply) if reply.first() == Some(&0x01) => {
                self.inner.app_calls_sent.fetch_add(1, Ordering::Relaxed);
                debug!("{label}: delivered in {:?}", start.elapsed());
            }
            Ok(_) => debug!("{label}: NACK from Party {target_pid} (best-effort, not retried)"),
            Err(e) => debug!("{label}: not delivered to Party {target_pid}: {e} (best-effort)"),
        }
    }

    /// [`Self::send_reliable`] for a Data chunk: runs inside a `chunk` span
    /// (peer, stream, seq, bytes) and feeds the per-peer telemetry.
    pub(super) async fn send_data_chunk(
        &self,
        target_pid: usize,
        data: Vec<u8>,
        chunk: ChunkMeta,
    ) -> Result<(), MarketError> {
        let span = tracing::debug_span!(
            target: TARGET,
            "chunk",
            peer = target_pid,
            stream = chunk.stream_id,
            seq = chunk.seq,
            bytes = chunk.bytes,
        );
        self.send_with_retries(target_pid, data, "Data", Some(chunk))
            .instrument(span)
            .await
    }

    /// Shared retry loop behind [`Self::send_reliable`] and
    /// [`Self::send_data_chunk`].
    ///
    /// Takes ownership of `data` rather than borrowing it.  `app_call`
    /// consumes its `Vec<u8>` argument unconditionally (even on failure, the
    /// bytes are not handed back), so retrying requires a live copy of the
    /// payload until we know no further attempt will be made.  We therefore
    /// clone for every attempt except the last one we're allowed to make,
    /// which moves the buffer directly instead of cloning it needlessly.
    #[allow(clippy::too_many_lines)]
    async fn send_with_retries(
        &self,
        target_pid: usize,
        data: Vec<u8>,
        label: &str,
        chunk: Option<ChunkMeta>,
    ) -> Result<(), MarketError> {
        let send_start = Instant::now();
        let peer_stats = chunk.and_then(|_| self.inner.stats.peer(target_pid));
        let mut backoff = Backoff::for_sends();
        let mut data = Some(data);
        for attempt in 0u32..MAX_SEND_RETRIES {
            let ctx = match self.inner.routing.mpc() {
                Ok(c) => c,
                Err(e) => {
                    warn!("{label} attempt {attempt}: no routing context: {e}");
                    if let Some(s) = peer_stats {
                        s.record_retry();
                    }
                    tokio::time::sleep(backoff.next_delay()).await;
                    continue;
                }
            };
            let Some(route) = self.get_party_route(target_pid).await else {
                warn!("{label} attempt {attempt}: no route for Party {target_pid}");
                if let Some(s) = peer_stats {
                    s.record_retry();
                }
                tokio::time::sleep(backoff.next_delay()).await;
                continue;
            };

            // Move on the last permitted attempt (no further retry will be
            // made regardless of outcome); clone otherwise so `data` survives
            // for a possible retry.
            let is_last_attempt = attempt + 1 == MAX_SEND_RETRIES;
            let payload = if is_last_attempt {
                data.take().unwrap_or_default()
            } else {
                data.clone().unwrap_or_default()
            };

            let call_start = Instant::now();
            trace!(target: TARGET, attempt, "app_call start");
            let result = ctx.app_call(Target::RouteId(route), payload).await;
            let rtt = call_start.elapsed();

            // ACK = [0x01], NACK = [0x00] (tunnel not ready)
            let failure = match result {
                Ok(reply) if reply.first() == Some(&0x01) => None,
                Ok(_) => Some(("nack", None)),
                Err(e) => Some((stats::api_error_kind(&e), Some(e))),
            };
            if rtt >= SLOW_THRESHOLD {
                let outcome = failure.as_ref().map_or("ack", |(kind, _)| *kind);
                if let Some(s) = peer_stats {
                    s.record_slow_call();
                }
                if let Some(c) = chunk {
                    warn!(
                        target: TARGET,
                        peer = target_pid,
                        stream = c.stream_id,
                        seq = c.seq,
                        bytes = c.bytes,
                        attempt,
                        rtt_ms = micros(rtt) / 1000,
                        outcome,
                        "slow app_call"
                    );
                } else {
                    warn!(
                        target: TARGET,
                        peer = target_pid,
                        what = label,
                        attempt,
                        rtt_ms = micros(rtt) / 1000,
                        outcome,
                        "slow app_call"
                    );
                }
            }

            let Some((kind, error)) = failure else {
                self.inner.app_calls_sent.fetch_add(1, Ordering::Relaxed);
                if let Some(c) = chunk {
                    let total = c.enqueued.elapsed();
                    if let Some(s) = peer_stats {
                        s.record_ack(c.bytes, rtt, total);
                    }
                    debug!(
                        target: TARGET,
                        attempt,
                        rtt_us = micros(rtt),
                        queued_us = micros(send_start.saturating_duration_since(c.enqueued)),
                        total_us = micros(total),
                        "chunk acked"
                    );
                } else {
                    debug!(
                        "{label}: delivered in {:?} ({attempt} retries)",
                        send_start.elapsed()
                    );
                }
                return Ok(());
            };

            let delay = backoff.next_delay();
            if let Some(s) = peer_stats {
                s.record_retry();
            }
            if chunk.is_some() {
                debug!(
                    target: TARGET,
                    attempt,
                    error_kind = kind,
                    error = error.as_ref().map(tracing::field::display),
                    rtt_us = micros(rtt),
                    backoff_ms = micros(delay) / 1000,
                    "app_call failed"
                );
            }
            match error {
                // NACK: peer's tunnel proxy not ready yet; retry
                None => {
                    debug!("{label} attempt {attempt}: NACK from Party {target_pid} - retrying");
                }
                Some(e) => {
                    let e = MarketError::from(e);
                    if e.is_route_invalid() {
                        debug!("{label} attempt {attempt}: {e} - reimporting route");
                        self.reimport_party_route(target_pid).await;
                    } else if e.is_transient() {
                        debug!("{label} attempt {attempt}: transient failure: {e} - retrying");
                    } else {
                        if let Some(s) = peer_stats {
                            s.record_failed_chunk();
                        }
                        error!("{label}: non-retryable failure: {e}");
                        return Err(e);
                    }
                }
            }
            tokio::time::sleep(delay).await;
        }
        if let Some(s) = peer_stats {
            s.record_failed_chunk();
        }
        error!(
            "{label}: gave up after {MAX_SEND_RETRIES} retries ({:?} elapsed)",
            send_start.elapsed()
        );
        Err(MarketError::Network(format!(
            "{label}: delivery failed after {MAX_SEND_RETRIES} retries"
        )))
    }

    /// Deliver a Data chunk through its stream's reorder buffer.
    ///
    /// Returns the chunks that are ready to write to TCP, in seq order.
    async fn deliver_ordered(
        &self,
        session_key: SessionKey,
        chunk: InboundChunk,
    ) -> Vec<InboundChunk> {
        let (peer, stream) = session_key;
        let seq = chunk.seq;
        let outcome = self
            .inner
            .recv_state
            .lock()
            .await
            .entry(session_key)
            .or_default()
            .push(chunk, MAX_REORDER_BUFFER_GAP);
        let peer_stats = self.inner.stats.peer(peer);

        match outcome {
            Reorder::Ready { chunks, closed_gap } => {
                if let Some(gap) = closed_gap {
                    if let Some(s) = peer_stats {
                        s.record_gap_closed(gap.wait);
                    }
                    if gap.wait >= SLOW_THRESHOLD {
                        warn!(
                            target: TARGET,
                            peer,
                            stream,
                            missing_seq = seq,
                            highest_buffered = gap.highest_buffered,
                            released = chunks.len(),
                            wait_ms = micros(gap.wait) / 1000,
                            "slow reorder gap"
                        );
                    } else {
                        debug!(
                            target: TARGET,
                            peer,
                            stream,
                            missing_seq = seq,
                            highest_buffered = gap.highest_buffered,
                            released = chunks.len(),
                            wait_us = micros(gap.wait),
                            "reorder gap closed"
                        );
                    }
                }
                chunks
            }
            Reorder::Buffered {
                missing_seq,
                depth,
                opened_gap,
            } => {
                if let Some(s) = peer_stats {
                    s.record_gap_depth(depth);
                }
                if opened_gap {
                    debug!(target: TARGET, peer, stream, missing_seq, seq, "reorder gap opened");
                } else {
                    trace!(target: TARGET, peer, stream, missing_seq, seq, depth, "chunk buffered");
                }
                Vec::new()
            }
            // Gap detection: if too many messages are buffered, the missing
            // ones were likely lost (dead route).  Skipping ahead would
            // silently corrupt the MP-SPDZ byte stream, so instead fail
            // loudly and cancel the tunnel — the sender side already
            // cancels after MAX_SEND_RETRIES failed retries, so the
            // receiver must not paper over a permanent gap either.
            Reorder::Overflow {
                missing_seq,
                lowest_buffered,
                depth,
            } => {
                error!(
                    "Reorder: unrecoverable gap for session ({}, {}): {} buffered msgs, \
                     expected seq {} but lowest buffered is {:?}. Missing seq range \
                     [{}, {:?}). Cancelling tunnel proxy to avoid corrupting the \
                     MP-SPDZ byte stream.",
                    peer, stream, depth, missing_seq, lowest_buffered, missing_seq, lowest_buffered,
                );
                self.inner.cancel_token.cancel();
                Vec::new()
            }
            // Duplicate (seq < next_seq): a retry whose original attempt was
            // delivered after all. Expected and harmless (the caller still
            // ACKs it), so it is not worth a warning.
            Reorder::Duplicate => {
                debug!(
                    target: TARGET,
                    peer, stream, seq, "discarding duplicate chunk"
                );
                Vec::new()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::OfflineVeilid;

    /// Two-party tunnel proxy (we are party 0) on an offline Veilid API.
    pub(super) fn offline_proxy(
        api: &VeilidAPI,
        live_routes: Option<Arc<Mutex<HashMap<PublicKey, RouteId>>>>,
        party_pubkeys: HashMap<usize, PublicKey>,
    ) -> MpcTunnelProxy {
        let me = SigningKey::from_bytes(&[1u8; 32]);
        let peer = SigningKey::from_bytes(&[2u8; 32]);
        MpcTunnelProxy::new(MpcTunnelConfig {
            api: api.clone(),
            routing: RoutingContexts::new(api.clone()),
            party_id: 0,
            session_id: "unit-test-session".into(),
            party_routes: HashMap::new(),
            party_blobs: HashMap::new(),
            node_offset: 2000,
            port_slot: 0,
            signing_key: me.clone(),
            party_signers: HashMap::from([
                (0, me.verifying_key().to_bytes()),
                (1, peer.verifying_key().to_bytes()),
            ]),
            live_routes,
            live_blobs: None,
            party_pubkeys,
        })
    }

    #[tokio::test]
    async fn route_update_replaces_live_route_and_blob() {
        use crate::mocks::{make_test_public_key, make_test_route_id};
        let veilid = OfflineVeilid::start().await;
        let peer_pk = make_test_public_key(2);
        let old_route = make_test_route_id(1);
        let new_route = make_test_route_id(2);
        let live = Arc::new(Mutex::new(HashMap::from([(
            peer_pk.clone(),
            old_route.clone(),
        )])));
        let live_blobs = Arc::new(Mutex::new(HashMap::from([(peer_pk.clone(), vec![1u8])])));
        let mut proxy = offline_proxy(
            &veilid.api,
            Some(live.clone()),
            HashMap::from([(1, peer_pk.clone())]),
        );
        Arc::get_mut(&mut proxy.inner).unwrap().live_blobs = Some(live_blobs.clone());
        assert_eq!(proxy.get_party_route(1).await, Some(old_route));

        proxy
            .apply_route_update(1, new_route.clone(), vec![2u8])
            .await;

        assert_eq!(proxy.get_party_route(1).await, Some(new_route.clone()));
        assert_eq!(live.lock().await.get(&peer_pk), Some(&new_route));
        assert_eq!(live_blobs.lock().await.get(&peer_pk), Some(&vec![2u8]));
        assert_eq!(
            proxy.inner.party_blobs.lock().await.get(&1),
            Some(&vec![2u8])
        );
        drop(proxy);
        veilid.shutdown().await;
    }

    #[tokio::test]
    async fn cleanup_clears_sessions_even_when_lock_is_busy() {
        let veilid = OfflineVeilid::start().await;
        let proxy = offline_proxy(&veilid.api, None, HashMap::new());
        let (tx, _rx) = mpsc::channel(1);
        proxy.inner.sessions.lock().await.insert((1, 0), tx);
        proxy.inner.send_seqs.lock().await.insert((1, 0), 5);

        let busy = proxy.inner.sessions.lock().await;
        proxy.cleanup();
        assert!(proxy.inner.cancel_token.is_cancelled());
        assert!(proxy.inner.send_seqs.lock().await.is_empty());
        drop(busy);

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !proxy.inner.sessions.lock().await.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("sessions cleared once the busy lock is released");
        drop(proxy);
        veilid.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn data_racing_open_is_never_stranded_in_pending() {
        let veilid = OfflineVeilid::start().await;
        let proxy = offline_proxy(&veilid.api, None, HashMap::new());

        for stream_id in 0..200u64 {
            let key: SessionKey = (1, stream_id);
            let (tx, _rx) = mpsc::channel(1);
            let p_data = proxy.clone();
            let p_open = proxy.clone();
            let data = tokio::spawn(async move {
                p_data
                    .buffer_if_no_session(key, InboundChunk::new(0, vec![0xAA]))
                    .await
                    .unwrap()
            });
            let open = tokio::spawn(async move { p_open.register_session(key, || tx).await });
            let direct = data.await.unwrap();
            let (_, drained) = open.await.unwrap().expect("first Open registers");

            // Exactly one path must own the payload: direct delivery (session
            // already open) or the Open handler's drain.  Never left behind.
            let drained_len = drained.map_or(0, |d| d.len());
            assert_eq!(usize::from(direct.is_some()) + drained_len, 1);
            assert!(
                !proxy.inner.pending_data.lock().await.contains_key(&key),
                "payload stranded in pending_data for stream {stream_id}"
            );
        }

        // A second Open for an existing session must not register again.
        let (tx, _rx) = mpsc::channel(1);
        assert!(proxy.register_session((1, 0), || tx).await.is_none());
        drop(proxy);
        veilid.shutdown().await;
    }

    #[test]
    fn test_mpc_message_open_roundtrip() {
        let msg = MpcMessage::Open {
            source_party_id: 5,
            stream_id: 42,
        };
        let bytes = bincode::serialize(&msg).unwrap();
        let decoded: MpcMessage = bincode::deserialize(&bytes).unwrap();
        match decoded {
            MpcMessage::Open {
                source_party_id,
                stream_id,
            } => {
                assert_eq!(source_party_id, 5);
                assert_eq!(stream_id, 42);
            }
            other => panic!("Expected Open, got {other:?}"),
        }
    }

    #[test]
    fn test_mpc_message_data_roundtrip() {
        let payload = vec![1, 2, 3, 4, 5];
        let msg = MpcMessage::Data {
            source_party_id: 2,
            stream_id: 0,
            seq: 0,
            payload: payload.clone(),
        };
        let bytes = bincode::serialize(&msg).unwrap();
        let decoded: MpcMessage = bincode::deserialize(&bytes).unwrap();
        match decoded {
            MpcMessage::Data {
                source_party_id,
                stream_id,
                seq,
                payload: decoded_payload,
            } => {
                assert_eq!(source_party_id, 2);
                assert_eq!(stream_id, 0);
                assert_eq!(seq, 0);
                assert_eq!(decoded_payload, payload);
            }
            other => panic!("Expected Data, got {other:?}"),
        }
    }

    #[test]
    fn test_mpc_message_close_roundtrip() {
        let msg = MpcMessage::Close {
            source_party_id: 0,
            stream_id: 1,
        };
        let bytes = bincode::serialize(&msg).unwrap();
        let decoded: MpcMessage = bincode::deserialize(&bytes).unwrap();
        match decoded {
            MpcMessage::Close {
                source_party_id,
                stream_id,
            } => {
                assert_eq!(source_party_id, 0);
                assert_eq!(stream_id, 1);
            }
            other => panic!("Expected Close, got {other:?}"),
        }
    }

    #[test]
    fn test_mpc_message_data_large_payload() {
        let payload = vec![0xAB; 32 * 1024]; // 32KB (Veilid max)
        let msg = MpcMessage::Data {
            source_party_id: 1,
            stream_id: 0,
            seq: 0,
            payload: payload.clone(),
        };
        let bytes = bincode::serialize(&msg).unwrap();
        let decoded: MpcMessage = bincode::deserialize(&bytes).unwrap();
        match decoded {
            MpcMessage::Data {
                payload: decoded_payload,
                ..
            } => {
                assert_eq!(decoded_payload.len(), 32 * 1024);
                assert_eq!(decoded_payload, payload);
            }
            other => panic!("Expected Data, got {other:?}"),
        }
    }

    #[test]
    fn test_mpc_message_data_empty_payload() {
        let msg = MpcMessage::Data {
            source_party_id: 3,
            stream_id: 7,
            seq: 0,
            payload: vec![],
        };
        let bytes = bincode::serialize(&msg).unwrap();
        let decoded: MpcMessage = bincode::deserialize(&bytes).unwrap();
        match decoded {
            MpcMessage::Data {
                source_party_id,
                stream_id,
                seq,
                payload,
            } => {
                assert_eq!(source_party_id, 3);
                assert_eq!(stream_id, 7);
                assert_eq!(seq, 0);
                assert!(payload.is_empty());
            }
            other => panic!("Expected Data, got {other:?}"),
        }
    }

    #[test]
    fn test_base_port_calculation() {
        assert_eq!(base_port_for_offset(0), 5000);
        assert_eq!(base_port_for_offset(5), 5120);
        assert_eq!(base_port_for_offset(6), 5144);
        assert_eq!(base_port_for_offset(7), 5168);
    }

    #[test]
    fn test_listen_port_calculation() {
        let base = base_port_for_offset(5); // 5120
        assert_eq!(party_port(base, 0), 5120);
        assert_eq!(party_port(base, 1), 5121);
        assert_eq!(party_port(base, 2), 5122);

        let base = base_port_for_offset(7); // 5168
        assert_eq!(party_port(base, 0), 5168);
        assert_eq!(party_port(base, 3), 5171);
    }

    #[test]
    fn test_mpc_envelope_roundtrip() {
        let msg = MpcMessage::Data {
            source_party_id: 1,
            stream_id: 7,
            seq: 42,
            payload: vec![0xDE, 0xAD],
        };
        let msg_bytes = bincode::serialize(&msg).unwrap();
        let envelope = MpcEnvelope {
            session_id: "VLD0:abc123".to_string(),
            message: msg_bytes.clone(),
        };
        let env_bytes = bincode::serialize(&envelope).unwrap();
        let decoded: MpcEnvelope = bincode::deserialize(&env_bytes).unwrap();
        assert_eq!(decoded.session_id, "VLD0:abc123");
        assert_eq!(decoded.message, msg_bytes);

        let inner: MpcMessage = bincode::deserialize(&decoded.message).unwrap();
        match inner {
            MpcMessage::Data {
                source_party_id,
                stream_id,
                seq,
                payload,
            } => {
                assert_eq!(source_party_id, 1);
                assert_eq!(stream_id, 7);
                assert_eq!(seq, 42);
                assert_eq!(payload, vec![0xDE, 0xAD]);
            }
            other => panic!("Expected Data, got {other:?}"),
        }
    }

    #[test]
    fn test_mpc_envelope_session_id_routing() {
        let msg = MpcMessage::Ping { source_party_id: 0 };
        let msg_bytes = bincode::serialize(&msg).unwrap();

        let env_a = MpcEnvelope {
            session_id: "auction-A".to_string(),
            message: msg_bytes.clone(),
        };
        let env_b = MpcEnvelope {
            session_id: "auction-B".to_string(),
            message: msg_bytes,
        };

        let bytes_a = bincode::serialize(&env_a).unwrap();
        let bytes_b = bincode::serialize(&env_b).unwrap();
        assert_ne!(bytes_a, bytes_b);

        let dec_a: MpcEnvelope = bincode::deserialize(&bytes_a).unwrap();
        let dec_b: MpcEnvelope = bincode::deserialize(&bytes_b).unwrap();
        assert_eq!(dec_a.session_id, "auction-A");
        assert_eq!(dec_b.session_id, "auction-B");
    }
}
