//! Outgoing MPC tunnel operations: route management and data sending.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use super::{ChunkMeta, MpcMessage, MpcTunnelProxy, SEND_PIPELINE_DEPTH};
use crate::error::{MarketError, MarketResult};
use crate::veilid::peer_routes::import_peer_route;
use veilid_core::RouteId;

impl MpcTunnelProxy {
    #[tracing::instrument(skip_all, fields(listen_port, target_pid))]
    pub(super) async fn run_outgoing_proxy(
        &self,
        listen_port: u16,
        target_pid: usize,
        cancel_token: CancellationToken,
    ) -> MarketResult<()> {
        let addr = format!("127.0.0.1:{listen_port}");
        let listener = TcpListener::bind(&addr)
            .await
            .map_err(|e| MarketError::Network(format!("Failed to bind proxy at {addr}: {e}")))?;

        info!(
            "Listening for MP-SPDZ connection to Party {} on port {}",
            target_pid, listen_port
        );

        // Accept loop: each MP-SPDZ connection is handled concurrently.
        // MP-SPDZ creates 2 connections per party pair ("machine" + "thread0"
        // players), so we must accept and forward all of them in parallel.
        loop {
            let socket = tokio::select! {
                result = listener.accept() => {
                    let (socket, _) = result?;
                    socket
                }
                () = cancel_token.cancelled() => {
                    info!("Proxy for Party {} shutting down via cancellation", target_pid);
                    break Ok(());
                }
            };

            let stream_id = self
                .inner
                .next_stream_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            debug!(
                "MP-SPDZ connected to proxy for Party {} (stream {})",
                target_pid, stream_id
            );

            let proxy = self.clone();
            let cancel = cancel_token.clone();
            tokio::spawn(async move {
                if let Err(e) = proxy
                    .handle_outgoing_connection(socket, target_pid, stream_id, cancel)
                    .await
                {
                    warn!(
                        "Outgoing connection to Party {} stream {} failed: {}",
                        target_pid, stream_id, e
                    );
                }
            });
        }
    }

    /// Handle a single outgoing MP-SPDZ connection through the tunnel.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn handle_outgoing_connection(
        &self,
        socket: tokio::net::TcpStream,
        target_pid: usize,
        stream_id: u64,
        cancel: CancellationToken,
    ) -> MarketResult<()> {
        let (mut rd, wr) = socket.into_split();
        let session_key = (target_pid, stream_id);

        // Register a writer task so reverse data (Veilid → local MP-SPDZ) is
        // applied without blocking the global sessions lock.
        {
            let sender = self.spawn_session_writer(session_key, wr);
            let mut sessions = self.inner.sessions.lock().await;
            sessions.insert(session_key, sender);
        }

        // Send Open via app_call (confirmed delivery).
        let open_msg = MpcMessage::Open {
            source_party_id: self.inner.party_id,
            stream_id,
        };
        let data = self.sign_mpc_message(&open_msg)?;
        let label = format!("Open to Party {target_pid} stream {stream_id}");
        // Tracks whether an Open has been ACKed yet (by the initial send below
        // or by the background re-sender), so the re-sender can stop as soon
        // as delivery is confirmed instead of blindly resending 12 times.
        let open_acked = Arc::new(AtomicBool::new(false));
        if let Err(e) = self.send_reliable(target_pid, data.clone(), &label).await {
            warn!(
                "Initial Open send to Party {} stream {} failed: {} - re-sender will retry",
                target_pid, stream_id, e
            );
        } else {
            open_acked.store(true, Ordering::Relaxed);
        }
        info!("Open sent to Party {} stream {}", target_pid, stream_id);

        // Spawn background re-sender: re-send Open every 5s to handle lost
        // messages, stopping as soon as any send (initial or re-send) is ACKed.
        {
            let proxy = self.clone();
            let cancel = self.inner.cancel_token.clone();
            let acked = Arc::clone(&open_acked);
            tokio::spawn(async move {
                for _ in 0..12 {
                    if acked.load(Ordering::Relaxed) || cancel.is_cancelled() {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(
                        crate::config::MPC_OPEN_RESEND_INTERVAL_SECS,
                    ))
                    .await;
                    if acked.load(Ordering::Relaxed) || cancel.is_cancelled() {
                        break;
                    }
                    if proxy
                        .send_reliable(target_pid, data.clone(), "Open re-send")
                        .await
                        .is_ok()
                    {
                        acked.store(true, Ordering::Relaxed);
                        break;
                    }
                }
            });
        }

        // Read loop: local TCP → Veilid
        let my_pid = self.inner.party_id;
        let mut buf = vec![0u8; 31000];
        let mut last_progress_log = std::time::Instant::now();
        let send_sem = Arc::new(Semaphore::new(SEND_PIPELINE_DEPTH as usize));
        let mut cancelled = false;
        loop {
            let n = tokio::select! {
                result = rd.read(&mut buf) => match result {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(e) => {
                        error!("TCP read error (stream {}): {}", stream_id, e);
                        break;
                    }
                },
                () = cancel.cancelled() => {
                    debug!("Outgoing connection stream {} cancelled", stream_id);
                    cancelled = true;
                    break;
                }
            };

            let enqueued = std::time::Instant::now();
            debug!(
                "Outgoing: read {} bytes from TCP for Party {} stream {}",
                n, target_pid, stream_id
            );

            let seq = self.next_send_seq(target_pid, stream_id).await;
            let chunk = ChunkMeta {
                stream_id,
                seq,
                bytes: n,
                enqueued,
            };
            self.note_chunk_enqueued(target_pid, &chunk);
            let msg = MpcMessage::Data {
                source_party_id: my_pid,
                stream_id,
                seq,
                payload: buf[..n].to_vec(),
            };
            let signed_data = self.sign_mpc_message(&msg)?;

            // Acquire pipeline slot, then send concurrently
            let Ok(permit) = Arc::clone(&send_sem).acquire_owned().await else {
                break; // semaphore closed, shutting down
            };
            let proxy = self.clone();
            let cancel_on_fail = cancel.clone();
            tokio::spawn(async move {
                if proxy
                    .send_data_chunk(target_pid, signed_data, chunk)
                    .await
                    .is_err()
                {
                    error!(
                        "Data P{my_pid}→P{target_pid} s{stream_id} seq{seq}: delivery failed - cancelling tunnel proxy"
                    );
                    cancel_on_fail.cancel();
                }
                drop(permit);
            });

            self.inner
                .bytes_sent
                .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
            self.log_traffic(super::TrafficDir::Sent, target_pid, &buf[..n], n)
                .await;

            // Log progress every 30s to confirm data flow at info level
            if last_progress_log.elapsed()
                >= std::time::Duration::from_secs(crate::config::MPC_PROGRESS_LOG_INTERVAL_SECS)
            {
                let total_sent = self
                    .inner
                    .bytes_sent
                    .load(std::sync::atomic::Ordering::Relaxed);
                info!(
                    "MPC data flow P{}→P{} s{}: {} bytes sent ({} msgs)",
                    my_pid,
                    target_pid,
                    stream_id,
                    total_sent,
                    seq + 1
                );
                last_progress_log = std::time::Instant::now();
            }
        }

        // On cancellation, skip the pipeline drain and Close send since we're
        // shutting down and need to release the socket promptly so that a
        // retry can re-bind the same port.
        if !cancelled {
            // Drain pipeline: wait for all in-flight sends before Close
            let _ = send_sem.acquire_many(SEND_PIPELINE_DEPTH).await;

            // Send Close via app_call (best-effort)
            let close_msg = MpcMessage::Close {
                source_party_id: my_pid,
                stream_id,
            };
            if let Ok(close_data) = self.sign_mpc_message(&close_msg) {
                let label = format!("Close P{my_pid}→P{target_pid} s{stream_id}");
                let _ = self.send_reliable(target_pid, close_data, &label).await;
            }
        }

        // Cleanup
        self.inner.sessions.lock().await.remove(&session_key);
        Ok(())
    }

    /// Re-import a party's route blob to refresh Veilid's LRU cache.
    pub(super) async fn reimport_party_route(&self, party_id: usize) -> Option<RouteId> {
        let blob = self
            .inner
            .party_blobs
            .lock()
            .await
            .get(&party_id)
            .cloned()?;
        match import_peer_route(&self.inner.api, blob) {
            Ok(route) => {
                self.inner
                    .party_routes
                    .lock()
                    .await
                    .insert(party_id, route.clone());
                Some(route)
            }
            Err(e) => {
                warn!("Failed to re-import route for Party {}: {}", party_id, e);
                None
            }
        }
    }

    /// Broadcast a RouteUpdate to all peers when our own receiving route changes.
    pub async fn broadcast_route_update(&self, new_blob: Vec<u8>) {
        let msg = MpcMessage::RouteUpdate {
            source_party_id: self.inner.party_id,
            route_blob: new_blob,
        };
        let Ok(data) = self.sign_mpc_message(&msg) else {
            warn!("Failed to sign RouteUpdate message");
            return;
        };

        let peer_pids: Vec<usize> = self
            .inner
            .signer_to_party
            .values()
            .filter(|&&pid| pid != self.inner.party_id)
            .copied()
            .collect();

        for pid in peer_pids {
            let label = format!("RouteUpdate P{}→P{}", self.inner.party_id, pid);
            let _ = self.send_reliable(pid, data.clone(), &label).await;
        }
        info!(
            "Broadcast RouteUpdate to {} peers",
            self.inner.signer_to_party.len().saturating_sub(1)
        );
    }

    /// Re-import the routes of parties whose current handle was reported dead.
    ///
    /// Parties on unaffected routes are left alone, and nothing is torn
    /// down: re-import is idempotent and in-flight sends keep their state.
    pub async fn handle_dead_routes(&self, dead: &[veilid_core::RouteId]) {
        if dead.is_empty() {
            return;
        }
        let affected: Vec<usize> = self
            .inner
            .party_blobs
            .lock()
            .await
            .keys()
            .copied()
            .collect();
        let mut needed = Vec::new();
        for pid in affected {
            let snapshot = self.inner.party_routes.lock().await.get(&pid).cloned();
            let current = self.get_party_route(pid).await;
            if [snapshot, current]
                .iter()
                .flatten()
                .any(|r| dead.contains(r))
            {
                needed.push(pid);
            }
        }
        // Snapshot blobs without holding the lock across import calls.
        let blobs: Vec<(usize, Vec<u8>)> = {
            let party_blobs = self.inner.party_blobs.lock().await;
            needed
                .into_iter()
                .filter_map(|pid| party_blobs.get(&pid).map(|b| (pid, b.clone())))
                .collect()
        };
        for (pid, blob) in blobs {
            match import_peer_route(&self.inner.api, blob) {
                Ok(new_route) => {
                    self.inner.party_routes.lock().await.insert(pid, new_route);
                }
                Err(e) => {
                    warn!(
                        "Failed to reimport route for Party {} after route death: {}",
                        pid, e
                    );
                }
            }
        }
    }

    /// Record a peer's replacement route (from a `RouteUpdate`) in every map
    /// that routing consults.  `get_party_route` prefers the route manager's
    /// live map, and the manager's dead-route handler re-imports from its
    /// blob map, so updating only the tunnel's own snapshot left senders on
    /// the dead route (and a later route death re-imported the old blob).
    pub(super) async fn apply_route_update(&self, party_id: usize, route: RouteId, blob: Vec<u8>) {
        self.inner
            .party_routes
            .lock()
            .await
            .insert(party_id, route.clone());
        self.inner
            .party_blobs
            .lock()
            .await
            .insert(party_id, blob.clone());
        let Some(pubkey) = self.inner.party_pubkeys.get(&party_id) else {
            return;
        };
        if let Some(live) = &self.inner.live_routes {
            live.lock().await.insert(pubkey.clone(), route);
        }
        if let Some(live_blobs) = &self.inner.live_blobs {
            live_blobs.lock().await.insert(pubkey.clone(), blob);
        }
    }

    /// Get the current route for a party, preferring live routes from the
    /// route manager over the stale snapshot taken at tunnel proxy construction time.
    pub(super) async fn get_party_route(&self, party_id: usize) -> Option<RouteId> {
        // Try live routes first (shared with MpcRouteManager, continuously updated)
        if let Some(live) = &self.inner.live_routes {
            if let Some(pubkey) = self.inner.party_pubkeys.get(&party_id) {
                let route = live.lock().await.get(pubkey).cloned();
                if let Some(route) = route {
                    return Some(route);
                }
            }
        }
        // Fall back to snapshot routes from construction time
        self.inner.party_routes.lock().await.get(&party_id).cloned()
    }

    /// Get the next send sequence number for a (target, stream) pair.
    pub(super) async fn next_send_seq(&self, target_pid: usize, stream_id: u64) -> u64 {
        let mut seqs = self.inner.send_seqs.lock().await;
        let entry = seqs.entry((target_pid, stream_id)).or_insert(0);
        let seq = *entry;
        *entry += 1;
        drop(seqs);
        seq
    }
}
