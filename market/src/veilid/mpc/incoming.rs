//! Incoming MPC tunnel operations: message processing and connection handling.

use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tracing::{debug, error, info, warn};

use super::reorder::InboundChunk;
use super::stats::TARGET;
use super::{party_port, ChunkMeta, MpcMessage, MpcTunnelProxy, SessionKey, SEND_PIPELINE_DEPTH};
use crate::error::{MarketError, MarketResult};
use crate::veilid::bid_announcement::bincode_deserialize_limited;
use crate::veilid::peer_routes::import_peer_route;

impl MpcTunnelProxy {
    /// Process incoming MPC message bytes (inner `MpcMessage` already extracted
    /// from the [`MpcEnvelope`] by the coordinator's routing layer).
    ///
    /// `signer` is the Ed25519 verifying key from the envelope. The method
    /// verifies that the claimed `source_party_id` matches the signer via the
    /// `signer_to_party` reverse mapping built at construction.
    #[allow(clippy::too_many_lines)]
    #[tracing::instrument(skip_all)]
    pub async fn process_message(&self, message: Vec<u8>, signer: [u8; 32]) -> MarketResult<()> {
        let mpc_msg: MpcMessage = bincode_deserialize_limited(&message)?;

        // Authenticate: verify the signer corresponds to the claimed party ID.
        let claimed_party = match &mpc_msg {
            MpcMessage::Open {
                source_party_id, ..
            }
            | MpcMessage::Data {
                source_party_id, ..
            }
            | MpcMessage::Close {
                source_party_id, ..
            }
            | MpcMessage::Ping {
                source_party_id, ..
            }
            | MpcMessage::RouteUpdate {
                source_party_id, ..
            }
            | MpcMessage::SynAckComplete {
                source_party_id, ..
            } => *source_party_id,
        };
        if let Some(&expected_party) = self.inner.signer_to_party.get(&signer) {
            if expected_party != claimed_party {
                warn!(
                    "MPC tunnel auth failed: signer maps to party {} but message claims party {}",
                    expected_party, claimed_party
                );
                return Err(MarketError::Crypto("MPC tunnel party ID mismatch".into()));
            }
        } else {
            warn!(
                "MPC tunnel: unknown signer {}, rejecting message",
                hex::encode(signer)
            );
            return Err(MarketError::Crypto(
                "MPC tunnel message from unknown signer".into(),
            ));
        }

        match mpc_msg {
            MpcMessage::Open {
                source_party_id,
                stream_id,
            } => {
                self.handle_open(source_party_id, stream_id).await?;
            }
            MpcMessage::Data {
                source_party_id,
                stream_id,
                seq,
                payload,
            } => {
                self.handle_data(source_party_id, stream_id, seq, payload)
                    .await?;
            }
            MpcMessage::Close {
                source_party_id,
                stream_id,
            } => {
                let session_key: SessionKey = (source_party_id, stream_id);
                info!(
                    "Received CLOSE from Party {} stream {}",
                    source_party_id, stream_id
                );
                let mut sessions = self.inner.sessions.lock().await;
                sessions.remove(&session_key);
                drop(sessions);
                let mut pending = self.inner.pending_data.lock().await;
                pending.remove(&session_key);
                drop(pending);
                self.inner.recv_state.lock().await.remove(&session_key);
                self.inner.delivery_locks.lock().await.remove(&session_key);
                self.inner
                    .send_seqs
                    .lock()
                    .await
                    .remove(&(source_party_id, stream_id));
            }
            MpcMessage::Ping { source_party_id } => {
                debug!("Received Ping from Party {}", source_party_id);
                let was_new = self
                    .inner
                    .syn_ack_received
                    .lock()
                    .await
                    .insert(source_party_id);
                self.inner.syn_ack_notify.notify_waiters();

                // Echo back a Ping so the sender also sees us (ACK).
                // Only on first receipt to avoid infinite ping-pong.
                if was_new {
                    let ack = MpcMessage::Ping {
                        source_party_id: self.inner.party_id,
                    };
                    if let Ok(data) = self.sign_mpc_message(&ack) {
                        let label = format!("Ack P{}→P{}", self.inner.party_id, source_party_id);
                        let proxy = self.clone();
                        tokio::spawn(async move {
                            let _ = proxy.send_reliable(source_party_id, data, &label).await;
                        });
                    }
                }
            }
            MpcMessage::SynAckComplete { source_party_id } => {
                debug!("Received SynAckComplete from Party {}", source_party_id);
                self.inner
                    .syn_ack_complete_received
                    .lock()
                    .await
                    .insert(source_party_id);
                self.inner.syn_ack_complete_notify.notify_waiters();
            }
            MpcMessage::RouteUpdate {
                source_party_id,
                route_blob,
            } => {
                info!(
                    "Received RouteUpdate from Party {} ({} bytes)",
                    source_party_id,
                    route_blob.len()
                );
                match import_peer_route(&self.inner.api, route_blob.clone()) {
                    Ok(new_route) => {
                        self.apply_route_update(source_party_id, new_route.clone(), route_blob)
                            .await;
                        info!(
                            "Updated route for Party {} to {}",
                            source_party_id, new_route
                        );
                    }
                    Err(e) => {
                        warn!(
                            "Failed to import RouteUpdate blob from Party {}: {}",
                            source_party_id, e
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Handle an incoming Open message: connect to local MP-SPDZ and set up session.
    #[allow(clippy::too_many_lines)]
    async fn handle_open(&self, source_party_id: usize, stream_id: u64) -> MarketResult<()> {
        let session_key: SessionKey = (source_party_id, stream_id);

        // Dedup: if a session already exists, this Open is a retransmit.
        if self.inner.sessions.lock().await.contains_key(&session_key) {
            debug!(
                "Duplicate Open for ({}, {}), ignoring",
                source_party_id, stream_id
            );
            return Ok(());
        }

        info!(
            "Received OPEN from Party {} stream {}",
            source_party_id, stream_id
        );

        let local_target_port = party_port(self.inner.base_port, self.inner.party_id);
        let addr = format!("127.0.0.1:{local_target_port}");

        // Serialize connections to local MP-SPDZ.  The mutex ensures one TCP
        // connect at a time.  The delay after connect gives the ServerSocket
        // time to accept() and read the identity before we release the lock.
        let stream = {
            let _guard = self.inner.local_connect_mutex.lock().await;
            let mut attempt = 0u8;
            let result = loop {
                match TcpStream::connect(&addr).await {
                    Ok(s) => break Some(s),
                    Err(e) if attempt < 30 => {
                        debug!(
                            "Local MP-SPDZ not ready at {} (attempt {}): {}",
                            addr,
                            attempt + 1,
                            e
                        );
                        attempt += 1;
                        tokio::time::sleep(std::time::Duration::from_secs(
                            crate::config::MPC_ACCEPT_RETRY_SECS,
                        ))
                        .await;
                    }
                    Err(e) => {
                        error!(
                            "Failed to connect to local MP-SPDZ at {} after {} attempts: {}",
                            addr,
                            attempt + 1,
                            e
                        );
                        break None;
                    }
                }
            };
            if result.is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(
                    crate::config::MPC_POST_ACCEPT_DELAY_MS,
                ))
                .await;
            }
            result
        };

        if let Some(stream) = stream {
            info!(
                "Open: connected to local MP-SPDZ at {} for ({}, {})",
                addr, source_party_id, stream_id
            );
            let (mut rd, wr) = stream.into_split();

            // Held until the buffered payloads are on the writer channel, so no
            // concurrent Data message for this stream can interleave.
            let delivery_guard = self.lock_session_delivery(session_key).await;

            // Atomic check-and-insert: another concurrent Open may have won the
            // race while we were connecting.  Drop the duplicate connection.
            //
            // The writer task is spawned only after we know we've won the
            // race, inside the same critical section as the check, so the
            // check-and-insert remains atomic w.r.t. other Open handlers.
            let Some((session_count, buffered)) = self
                .register_session(session_key, || self.spawn_session_writer(session_key, wr))
                .await
            else {
                warn!(
                    "Open: race detected - session ({}, {}) already inserted by concurrent Open, dropping duplicate TCP connection",
                    source_party_id, stream_id
                );
                return Ok(());
            };
            info!(
                "Open handler: session ({}, {}) created (total: {})",
                source_party_id, stream_id, session_count
            );

            // Flush any buffered data that arrived before this Open.
            if let Some(buffered) = buffered {
                let mut to_write = Vec::new();
                for chunk in buffered {
                    let ordered = self.deliver_ordered(session_key, chunk).await;
                    to_write.extend(ordered);
                }
                if !to_write.is_empty() {
                    info!(
                        "Open: flushing {} pending payloads ({} bytes total) for ({}, {})",
                        to_write.len(),
                        to_write.iter().map(|c| c.payload.len()).sum::<usize>(),
                        source_party_id,
                        stream_id
                    );
                    self.enqueue_ordered_payloads(session_key, source_party_id, to_write)
                        .await;
                }
            }
            drop(delivery_guard);

            // Spawn response read loop (local MP-SPDZ → Veilid → source party)
            let proxy = self.clone();
            let target_pid = source_party_id;
            let my_pid = self.inner.party_id;
            let cancel = self.inner.cancel_token.clone();

            tokio::spawn(async move {
                let mut buf = vec![0u8; 31000];
                let reply_sem = Arc::new(Semaphore::new(SEND_PIPELINE_DEPTH as usize));
                loop {
                    let n = match rd.read(&mut buf).await {
                        Ok(0) => {
                            info!(
                                "Response relay: local MP-SPDZ closed connection for ({}, {})",
                                target_pid, stream_id
                            );
                            break;
                        }
                        Err(e) => {
                            error!(
                                "Response relay: TCP read error for ({}, {}): {} - \
                                 sending Close to remote peer",
                                target_pid, stream_id, e
                            );
                            // Notify remote peer so its MP-SPDZ doesn't hang
                            let close_msg = MpcMessage::Close {
                                source_party_id: my_pid,
                                stream_id,
                            };
                            if let Ok(close_data) = proxy.sign_mpc_message(&close_msg) {
                                let label = format!(
                                    "Close (on error) P{my_pid}→P{target_pid} s{stream_id}"
                                );
                                let _ = proxy.send_reliable(target_pid, close_data, &label).await;
                            }
                            break;
                        }
                        Ok(n) => n,
                    };

                    let enqueued = std::time::Instant::now();
                    debug!(
                        "Response relay: read {} bytes from local MP-SPDZ for ({}, {})",
                        n, target_pid, stream_id
                    );

                    proxy
                        .inner
                        .bytes_sent
                        .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
                    proxy
                        .log_traffic(super::TrafficDir::Sent, target_pid, &buf[..n], n)
                        .await;

                    let seq = proxy.next_send_seq(target_pid, stream_id).await;
                    let chunk = ChunkMeta {
                        stream_id,
                        seq,
                        bytes: n,
                        enqueued,
                    };
                    proxy.note_chunk_enqueued(target_pid, &chunk);
                    let msg = MpcMessage::Data {
                        source_party_id: my_pid,
                        stream_id,
                        seq,
                        payload: buf[..n].to_vec(),
                    };
                    let Ok(data) = proxy.sign_mpc_message(&msg) else {
                        break;
                    };

                    let Ok(permit) = Arc::clone(&reply_sem).acquire_owned().await else {
                        break;
                    };
                    let p = proxy.clone();
                    let c = cancel.clone();
                    tokio::spawn(async move {
                        if p.send_data_chunk(target_pid, data, chunk).await.is_err() {
                            error!(
                                "Reply P{my_pid}→P{target_pid} s{stream_id} seq{seq}: delivery failed - cancelling tunnel proxy"
                            );
                            c.cancel();
                        }
                        drop(permit);
                    });
                }
                // Drain reply pipeline
                let _ = reply_sem.acquire_many(SEND_PIPELINE_DEPTH).await;
            });
        }
        Ok(())
    }

    /// Handle an incoming Data message: reorder and write to local session.
    async fn handle_data(
        &self,
        source_party_id: usize,
        stream_id: u64,
        seq: u64,
        payload: Vec<u8>,
    ) -> MarketResult<()> {
        let chunk = InboundChunk::new(seq, payload);
        let session_key: SessionKey = (source_party_id, stream_id);
        if let Some(s) = self.inner.stats.peer(source_party_id) {
            s.record_arrival(chunk.payload.len());
        }
        tracing::trace!(
            target: TARGET,
            peer = source_party_id,
            stream = stream_id,
            seq,
            bytes = chunk.payload.len(),
            "chunk arrived"
        );

        // Held until this message's in-order payloads are enqueued (see
        // `lock_session_delivery`): per-stream reorder -> enqueue stays atomic
        // w.r.t. concurrent Data handlers and the Open handler's pending flush.
        // Taken before `buffer_if_no_session`, matching the Open handler's
        // delivery-lock -> sessions-lock order.
        let _delivery_guard = self.lock_session_delivery(session_key).await;

        // Session not yet open: buffered with seq for reorder on flush.
        let arrived = chunk.arrived;
        let Some(chunk) = self.buffer_if_no_session(session_key, chunk).await? else {
            return Ok(());
        };

        // Reorder: deliver_ordered returns payloads ready to write in seq order
        let t_reorder = std::time::Instant::now();
        let ordered = self.deliver_ordered(session_key, chunk).await;
        let reorder_elapsed = t_reorder.elapsed();
        if ordered.is_empty() {
            debug!(
                "Data handler ({}, {}) seq {}: reorder {:?}, buffered (total {:?})",
                source_party_id,
                stream_id,
                seq,
                reorder_elapsed,
                arrived.elapsed()
            );
            return Ok(());
        }

        // Enqueue onto the session's writer channel; the writer task performs
        // the actual (potentially slow) TCP write, so this call — and the ACK
        // returned by `process_call` — do not wait on it.
        self.enqueue_ordered_payloads(session_key, source_party_id, ordered)
            .await;
        debug!(
            "Data handler ({}, {}) seq {}: reorder {:?}, total {:?}",
            source_party_id,
            stream_id,
            seq,
            reorder_elapsed,
            arrived.elapsed()
        );
        Ok(())
    }

    /// Insert a new session and take any data buffered for it, atomically
    /// w.r.t. [`Self::buffer_if_no_session`] (both run under the `sessions`
    /// lock; lock order is `sessions` → `pending_data`).
    ///
    /// `make_sender` is only invoked once we know we won the race, so a
    /// losing concurrent Open never spawns a writer task.  Returns `None` if
    /// the session already exists, else `(session_count, buffered_data)`.
    #[allow(clippy::type_complexity)]
    pub(super) async fn register_session(
        &self,
        session_key: SessionKey,
        make_sender: impl FnOnce() -> tokio::sync::mpsc::Sender<InboundChunk>,
    ) -> Option<(usize, Option<Vec<InboundChunk>>)> {
        let mut sessions = self.inner.sessions.lock().await;
        if sessions.contains_key(&session_key) {
            return None;
        }
        sessions.insert(session_key, make_sender());
        let buffered = self.inner.pending_data.lock().await.remove(&session_key);
        let count = sessions.len();
        drop(sessions);
        Some((count, buffered))
    }

    /// Buffer a Data payload if its session is not open yet.
    ///
    /// The existence check and the push happen under the same `sessions`
    /// lock that [`Self::register_session`] holds while inserting and
    /// draining, so a payload can never be pushed *after* the Open handler
    /// has already drained the buffer (which would strand that seq and stall
    /// the reorder buffer forever).  Returns the payload back if the session
    /// exists and it should be delivered directly.
    pub(super) async fn buffer_if_no_session(
        &self,
        session_key: SessionKey,
        chunk: InboundChunk,
    ) -> MarketResult<Option<InboundChunk>> {
        let sessions = self.inner.sessions.lock().await;
        if sessions.contains_key(&session_key) {
            return Ok(Some(chunk));
        }
        debug!(
            "Data: buffering seq {} ({} bytes) for pending session ({}, {})",
            chunk.seq,
            chunk.payload.len(),
            session_key.0,
            session_key.1
        );
        let mut pending = self.inner.pending_data.lock().await;
        let total: usize = pending
            .values()
            .flat_map(|v| v.iter())
            .map(|c| c.payload.len())
            .sum();
        if total + chunk.payload.len() > 10 * 1024 * 1024 {
            return Err(MarketError::Network(
                "MPC pending data buffer exceeded 10MB limit".into(),
            ));
        }
        pending.entry(session_key).or_default().push(chunk);
        drop(pending);
        drop(sessions);
        Ok(None)
    }

    /// Process an incoming `AppCall` for MPC tunnel messages.
    ///
    /// `message` contains the inner `MpcMessage` bytes (already extracted from
    /// the [`MpcEnvelope`] by the coordinator's routing layer).
    ///
    /// All MPC data is sent via `app_call` for confirmed delivery.
    /// Returns ACK `[0x01]` on success so the sender knows the data arrived.
    #[tracing::instrument(skip_all)]
    pub async fn process_call(&self, message: Vec<u8>, signer: [u8; 32]) -> MarketResult<Vec<u8>> {
        self.inner
            .app_calls_recv
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let call_start = std::time::Instant::now();
        // Peek at message type. Open still needs async spawn (30s+ TCP connect).
        let is_open = {
            let peek: MpcMessage = bincode_deserialize_limited(&message)?;
            matches!(peek, MpcMessage::Open { .. })
        };

        if is_open {
            let proxy = self.clone();
            tokio::spawn(async move {
                if let Err(e) = proxy.process_message(message, signer).await {
                    warn!("MPC tunnel Open processing error: {}", e);
                }
            });
        } else {
            self.process_message(message, signer).await?;
        }
        debug!("process_call: {:?}", call_start.elapsed());
        Ok(vec![0x01])
    }
}
