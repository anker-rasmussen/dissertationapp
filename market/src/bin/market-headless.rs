#![recursion_limit = "512"]
//! Headless market node for E2E testing.
//!
//! Runs a single Veilid node per process with JSON-over-stdio IPC.
//! Logging goes to stderr; stdout is reserved for the IPC protocol.
//!
//! Usage:
//!   market-headless --offset 36
//!
//! On startup, emits a `Ready` JSON line to stdout.
//! Then reads `TestCommand` JSON lines from stdin and writes `TestResponse` lines.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use market::actions::{create_and_publish_listing, submit_bid};
use market::shared_state::SharedAppState;
use market::{config, AuctionCoordinator, BidStorage, DevNetConfig, VeilidNode};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

// ── IPC types ────────────────────────────────────────────────────────

#[derive(Serialize)]
struct ReadyEvent {
    event: &'static str,
    node_id: String,
    signing_pubkey: String,
}

#[derive(Deserialize)]
#[serde(tag = "cmd")]
enum TestCommand {
    CreateListing {
        title: String,
        content: String,
        reserve_price: u64,
        duration_secs: u64,
    },
    PlaceBid {
        listing_key: String,
        amount: u64,
    },
    GetDecryptionKey {
        listing_key: String,
    },
    /// Wait until this node's broadcast route is created and, optionally,
    /// until it reads `min_peers` peers' routes from the master registry and
    /// estimates the network at `min_network_size` nodes or more.
    ///
    /// A node that attached with a near-empty routing table (estimated
    /// network size 0-2) places and looks up DHT records on the wrong nodes:
    /// its peers' reads of its records, and its reads of theirs, answer
    /// `KeyNotFound` for tens of seconds.
    WaitForRoutes {
        timeout_secs: u64,
        #[serde(default)]
        min_peers: usize,
        #[serde(default)]
        min_network_size: u64,
    },
    GetNodeId,
    Shutdown,
}

#[derive(Serialize)]
#[serde(tag = "status")]
enum TestResponse {
    Ok { data: Option<serde_json::Value> },
    Err { message: String },
}

// ── Helpers ──────────────────────────────────────────────────────────

/// What `WaitForRoutes` waits for, and what a node has reached so far.
#[derive(Debug, Default, Clone, Copy)]
struct Readiness {
    /// Own broadcast route created.
    route: bool,
    /// Peer routes readable from the master registry.
    peers: usize,
    /// Veilid's estimate of the reachable network size.
    network_size: u64,
    /// Live peers in the routing table (reported, not waited for).
    live_peers: u64,
}

impl Readiness {
    const fn satisfies(&self, target: &Self) -> bool {
        (self.route || !target.route)
            && self.peers >= target.peers
            && self.network_size >= target.network_size
    }
}

impl std::fmt::Display for Readiness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "route={} peers={} network_size={} live_peers={}",
            self.route, self.peers, self.network_size, self.live_peers
        )
    }
}

/// Current readiness; the registry is only read once the route exists and
/// peers are wanted (it is a network read).
async fn readiness(coordinator: &AuctionCoordinator, target: &Readiness) -> Readiness {
    let route = coordinator.has_broadcast_route().await;
    let peers = if route && target.peers > 0 {
        coordinator.visible_peer_count().await
    } else {
        0
    };
    let (network_size, live_peers) = coordinator.api().get_state().await.map_or((0, 0), |state| {
        (
            state.attachment.estimated_network_size.as_u64(),
            state.attachment.live_peer_count.as_u64(),
        )
    });
    Readiness {
        route,
        peers,
        network_size,
        live_peers,
    }
}

/// Poll [`readiness`] every second until it satisfies `target`.
/// Returns what was reached and when, or the last reading on timeout.
async fn wait_until_ready(
    coordinator: &AuctionCoordinator,
    target: &Readiness,
    timeout: std::time::Duration,
) -> Result<(Readiness, std::time::Duration), Readiness> {
    let start = std::time::Instant::now();
    loop {
        let now = readiness(coordinator, target).await;
        if now.satisfies(target) {
            return Ok((now, start.elapsed()));
        }
        if start.elapsed() >= timeout {
            return Err(now);
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

fn parse_offset() -> u16 {
    let args: Vec<String> = std::env::args().collect();
    for i in 0..args.len() {
        if args[i] == "--offset" {
            if let Some(val) = args.get(i + 1) {
                match val.parse() {
                    Ok(v) => return v,
                    Err(e) => {
                        eprintln!("ERROR: --offset must be a u16: {e}");
                        std::process::exit(1);
                    }
                }
            }
        }
    }
    eprintln!("Usage: market-headless --offset <u16>");
    std::process::exit(1);
}

fn init_logging_stderr() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,veilid_core=warn"));
    tracing_subscriber::registry()
        .with(filter)
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_ansi(false),
        )
        .init();
}

fn emit_json(value: &impl Serialize) {
    let line = serde_json::to_string(value).expect("JSON serialization failed");
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{}", line).expect("stdout write failed");
    stdout.flush().expect("stdout flush failed");
}

fn data_dir(offset: u16) -> PathBuf {
    std::env::temp_dir().join(format!("market-headless-{}", offset))
}

// ── Main ─────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    let offset = parse_offset();
    init_logging_stderr();
    info!("market-headless starting (offset={})", offset);

    // Clean + create data dir
    let dir = data_dir(offset);
    let _ = std::fs::remove_dir_all(&dir);
    if let Err(e) = std::fs::create_dir_all(&dir) {
        eprintln!("ERROR: Failed to create data dir {}: {e}", dir.display());
        std::process::exit(1);
    }

    // Create + start Veilid node
    let market_config = config::MarketConfig {
        insecure_storage: true,
        ..config::MarketConfig::from_env()
    };
    let mut devnet_config = DevNetConfig::from_market_config(&market_config);
    devnet_config.port_offset = offset;
    let mut node = VeilidNode::new(dir.clone(), &market_config).with_devnet(devnet_config);

    if let Err(e) = node.start().await {
        error!("Failed to start node: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = node.attach().await {
        error!("Failed to attach: {}", e);
        std::process::exit(1);
    }

    // Wait for attachment, then for enough peers, within one 180s budget
    let ready_timeout = std::time::Duration::from_secs(180);
    let start = std::time::Instant::now();
    if let Err(e) = node.wait_for_attachment(ready_timeout).await {
        error!("Node not ready after 180s: {}", e);
        std::process::exit(1);
    }
    let remaining = ready_timeout.saturating_sub(start.elapsed());
    let peers_ready = node
        .wait_for_state(remaining, |s| {
            s.is_attached && !s.node_ids.is_empty() && s.peer_count >= 4
        })
        .await;
    if let Some(state) = peers_ready {
        info!(
            "Node ready: {} peers, {} IDs ({}s)",
            state.peer_count,
            state.node_ids.len(),
            start.elapsed().as_secs()
        );
    } else {
        // Proceed anyway if attached with IDs
        let state = node.state();
        if !state.is_attached || state.node_ids.is_empty() {
            error!("Node not ready after 180s");
            std::process::exit(1);
        }
        warn!(
            "Peer wait timeout, proceeding with {} peers",
            state.peer_count
        );
    }

    // Build coordinator
    let node_state = node.state();
    let node_id_str = match node_state.node_ids.first() {
        Some(id) => id,
        None => {
            emit_json(&TestResponse::Err {
                message: "Node has no ID after attachment".into(),
            });
            std::process::exit(1);
        }
    };
    let my_node_id = match veilid_core::PublicKey::try_from(node_id_str.as_str()) {
        Ok(pk) => pk,
        Err(e) => {
            emit_json(&TestResponse::Err {
                message: format!("Invalid node ID: {e}"),
            });
            std::process::exit(1);
        }
    };

    let dht = match node.dht_operations() {
        Some(d) => d,
        None => {
            emit_json(&TestResponse::Err {
                message: "DHT not available".into(),
            });
            std::process::exit(1);
        }
    };
    let api = match node.api() {
        Some(a) => a.clone(),
        None => {
            emit_json(&TestResponse::Err {
                message: "API not available".into(),
            });
            std::process::exit(1);
        }
    };
    let bid_storage = BidStorage::new();
    if let Err(e) = bid_storage.attach_table_store(&api).await {
        warn!("Bid storage not persisted, bids will not survive a restart: {e}");
    }
    let shutdown = CancellationToken::new();
    let network_key = config::network_key();

    let coordinator = Arc::new(AuctionCoordinator::new(
        api,
        dht.clone(),
        my_node_id,
        node.identity_signing_key().clone(),
        bid_storage.clone(),
        offset,
        &network_key,
        shutdown.clone(),
    ));

    coordinator.clone().start_monitoring();

    // Build shared state
    let app_state = SharedAppState::new(bid_storage);
    *app_state.node_holder.write() = Some(node);
    *app_state.coordinator.write() = Some(coordinator.clone());

    // Spawn Veilid update loop
    let update_rx = {
        let holder = app_state.node_holder.read();
        drop(holder);
        let mut holder = app_state.node_holder.write();
        holder.as_mut().and_then(|n| n.take_update_receiver())
    };

    let coord_for_loop = coordinator.clone();
    tokio::spawn(async move {
        if let Some(mut rx) = update_rx {
            while let Some(update) = rx.recv().await {
                coord_for_loop.dispatch_veilid_update(update).await;
            }
        }
    });

    // Emit Ready
    let signing_pubkey = coordinator.signing_pubkey_hex();
    emit_json(&ReadyEvent {
        event: "Ready",
        node_id: node_id_str.clone(),
        signing_pubkey,
    });
    info!("Ready event emitted");

    // Command loop with signal handling
    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();
    let mut sigterm = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        Ok(s) => s,
        Err(e) => {
            eprintln!("ERROR: Failed to install SIGTERM handler: {e}");
            std::process::exit(1);
        }
    };

    loop {
        let line = tokio::select! {
            result = lines.next_line() => {
                match result {
                    Ok(Some(l)) => l,
                    Ok(None) => {
                        info!("stdin closed, shutting down");
                        break;
                    }
                    Err(e) => {
                        error!("stdin read error: {}", e);
                        break;
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                info!("Ctrl-C received in headless, shutting down");
                break;
            }
            _ = sigterm.recv() => {
                info!("SIGTERM received in headless, shutting down");
                break;
            }
        };

        let cmd: TestCommand = match serde_json::from_str(&line) {
            Ok(c) => c,
            Err(e) => {
                emit_json(&TestResponse::Err {
                    message: format!("Invalid command JSON: {}", e),
                });
                continue;
            }
        };

        match cmd {
            TestCommand::CreateListing {
                title,
                content,
                reserve_price,
                duration_secs,
            } => {
                let result = create_and_publish_listing(
                    &app_state,
                    &dht,
                    &title,
                    &content,
                    &reserve_price.to_string(),
                    &duration_secs.to_string(),
                )
                .await;
                match result {
                    Ok(r) => {
                        // Retrieve the decryption key from the coordinator
                        let listing_rk = match veilid_core::RecordKey::try_from(r.key.as_str()) {
                            Ok(k) => k,
                            Err(e) => {
                                emit_json(&TestResponse::Err {
                                    message: format!("Invalid listing key: {e}"),
                                });
                                continue;
                            }
                        };
                        let dec_key = coordinator.get_decryption_key(&listing_rk).await;
                        emit_json(&TestResponse::Ok {
                            data: Some(serde_json::json!({
                                "listing_key": r.key,
                                "decryption_key": dec_key,
                            })),
                        });
                    }
                    Err(e) => emit_json(&TestResponse::Err {
                        message: e.to_string(),
                    }),
                }
            }

            TestCommand::PlaceBid {
                listing_key,
                amount,
            } => {
                let result = submit_bid(&app_state, &dht, &listing_key, amount).await;
                match result {
                    Ok(_) => {
                        let listing_rk =
                            match veilid_core::RecordKey::try_from(listing_key.as_str()) {
                                Ok(k) => k,
                                Err(e) => {
                                    emit_json(&TestResponse::Err {
                                        message: format!("Invalid listing key: {e}"),
                                    });
                                    continue;
                                }
                            };
                        let bid_key = app_state.bid_storage.get_bid_key(&listing_rk).await;
                        emit_json(&TestResponse::Ok {
                            data: Some(serde_json::json!({
                                "bid_key": bid_key.map(|k| k.to_string()),
                            })),
                        });
                    }
                    Err(e) => emit_json(&TestResponse::Err {
                        message: e.to_string(),
                    }),
                }
            }

            TestCommand::GetDecryptionKey { listing_key } => {
                let key = match veilid_core::RecordKey::try_from(listing_key.as_str()) {
                    Ok(k) => coordinator.get_decryption_key(&k).await,
                    Err(e) => {
                        emit_json(&TestResponse::Err {
                            message: format!("Invalid listing key: {}", e),
                        });
                        continue;
                    }
                };
                emit_json(&TestResponse::Ok {
                    data: Some(serde_json::json!({ "key": key })),
                });
            }

            TestCommand::WaitForRoutes {
                timeout_secs,
                min_peers,
                min_network_size,
            } => {
                let target = Readiness {
                    route: true,
                    peers: min_peers,
                    network_size: min_network_size,
                    live_peers: 0,
                };
                let timeout = std::time::Duration::from_secs(timeout_secs);
                match wait_until_ready(&coordinator, &target, timeout).await {
                    Ok((reached, elapsed)) => {
                        info!("Ready for trials after {}s: {reached}", elapsed.as_secs());
                        emit_json(&TestResponse::Ok {
                            data: Some(serde_json::json!({
                                "elapsed_secs": elapsed.as_secs(),
                                "peers": reached.peers,
                                "network_size": reached.network_size,
                            })),
                        });
                    }
                    Err(last) => {
                        let message =
                            format!("Not ready after {timeout_secs}s: {last} (want {target})");
                        warn!("Route wait failed: {message}");
                        emit_json(&TestResponse::Err { message });
                    }
                }
            }

            TestCommand::GetNodeId => {
                emit_json(&TestResponse::Ok {
                    data: Some(serde_json::json!({ "node_id": node_id_str })),
                });
            }

            TestCommand::Shutdown => {
                info!("Shutdown command received");
                emit_json(&TestResponse::Ok { data: None });
                break;
            }
        }
    }

    // Graceful shutdown
    coordinator.shutdown().await;
    shutdown.cancel();
    let node = app_state.node_holder.write().take();
    if let Some(mut n) = node {
        let _ = n.detach().await;
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
    info!("Shutdown complete");
}
