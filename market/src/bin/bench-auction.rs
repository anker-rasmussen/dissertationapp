//! Benchmark binary for Veilid MPC auctions.
//!
//! Replaces the fragile bash `run_veilid_bench.sh` by reusing the same
//! `market-headless` process-per-node pattern that the E2E tests use.
//!
//! Usage:
//!   BENCH_PARTIES=3 BENCH_ITERS=3 MP_SPDZ_DIR=../../MP-SPDZ \
//!     cargo run --release --bin bench-auction

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use market::config;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};

// ── Configuration ────────────────────────────────────────────────────

struct BenchConfig {
    party_counts: Vec<usize>,
    devnet_sizes: Vec<u32>,
    iters: usize,
    auction_duration_secs: u64,
    out_path: PathBuf,
    skip_devnet_restart: bool,
    devnet_mode: DevnetMode,
    warmup: WarmupConfig,
}

impl BenchConfig {
    fn from_env() -> Self {
        Self {
            party_counts: env_list("BENCH_PARTIES", vec![3, 4, 5, 6, 8, 10]),
            devnet_sizes: env_list("BENCH_DEVNET_SIZES", vec![20]),
            iters: env_or("BENCH_ITERS", 3),
            auction_duration_secs: env_or("BENCH_AUCTION_DURATION", 15),
            out_path: PathBuf::from(
                std::env::var("BENCH_OUT")
                    .unwrap_or_else(|_| "bench-results/veilid_auction.csv".into()),
            ),
            skip_devnet_restart: std::env::var("BENCH_SKIP_DEVNET_RESTART").is_ok(),
            devnet_mode: DevnetMode::from_env(),
            warmup: WarmupConfig::from_env(),
        }
    }
}

/// Devnet lifecycle policy across iterations (`BENCH_DEVNET_MODE`).
///
/// `Cold` (default) restarts the playground devnet before every iteration -
/// the original/safe behaviour: each trial gets a fresh routing table with
/// no stale peer state left over from a previous protocol/party count.
/// `Warm` only restarts when `devnet_nodes` changes between iterations,
/// reusing the already-converged devnet across the (protocol, party count,
/// iteration) grid for that size - much faster for sweeps that hold devnet
/// size constant, at the cost of accumulated state (old routes, DHT records)
/// from prior trials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DevnetMode {
    Cold,
    Warm,
}

impl DevnetMode {
    fn from_env() -> Self {
        match std::env::var("BENCH_DEVNET_MODE").ok().as_deref() {
            Some("warm") => Self::Warm,
            _ => Self::Cold,
        }
    }
}

/// Warmup duration policy applied after the playground's ports all answer
/// TCP connects and before the harness starts spawning participants (the
/// final sleep in `playground_restart`).
///
/// WP5 asked us to investigate a convergence-gated `"converged"` mode that
/// would poll each devnet node's peer/attachment counts until they
/// stabilise. That signal doesn't cheaply exist here: `veilid-remote-api`
/// turned out to be the *server*-side implementation of veilid-server's IPC
/// JSON-RPC (used internally by `client_api.rs`), not a client library the
/// harness could link against; the only actual client is `veilid-cli`'s
/// bespoke IPC protocol (`client_api_connection.rs`), and the debug command
/// that exposes routing-table health (`debug buckets`) returns a
/// human-oriented text dump with no stable, parseable format - a poor poll
/// target for an automated harness. veilid-server also never logs
/// peer/attachment-state counts at `info` level (only reachable through that
/// same debug API), so there's no log line to grep either. Both routes would
/// require either shipping/parsing `veilid-cli`'s fragile text output or
/// hand-rolling its IPC protocol - neither is "cheap". We implement
/// `"scaled"` instead: warmup time grows with devnet size, since a bigger
/// devnet's full-mesh bootstrap genuinely does take longer to settle, without
/// depending on a readiness API that doesn't exist yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WarmupMode {
    Fixed,
    Scaled,
}

impl WarmupMode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Scaled => "scaled",
        }
    }
}

#[derive(Debug, Clone)]
struct WarmupConfig {
    mode: WarmupMode,
    /// Seconds used when `mode == Fixed` (`BENCH_WARMUP_SECS`, default 20).
    fixed_secs: u64,
    /// `"scaled"` base seconds before the per-node term (`BENCH_WARMUP_BASE_SECS`).
    base_secs: u64,
    /// `"scaled"` per-node contribution, in milliseconds (`BENCH_WARMUP_PER_NODE_MS`).
    per_node_ms: u64,
}

impl WarmupConfig {
    fn from_env() -> Self {
        // An explicit BENCH_WARMUP_SECS always means "fixed", regardless of
        // BENCH_WARMUP_MODE - it's the one override knob that always wins.
        let explicit_fixed_secs: Option<u64> = std::env::var("BENCH_WARMUP_SECS")
            .ok()
            .and_then(|v| v.parse().ok());
        let mode = if explicit_fixed_secs.is_some() {
            WarmupMode::Fixed
        } else {
            match std::env::var("BENCH_WARMUP_MODE").ok().as_deref() {
                Some("fixed") => WarmupMode::Fixed,
                _ => WarmupMode::Scaled,
            }
        };
        Self {
            mode,
            fixed_secs: explicit_fixed_secs.unwrap_or(20),
            base_secs: env_or("BENCH_WARMUP_BASE_SECS", 10),
            per_node_ms: env_or("BENCH_WARMUP_PER_NODE_MS", 500),
        }
    }

    /// Warmup duration to actually apply for a devnet of `devnet_nodes` size.
    fn secs_for(&self, devnet_nodes: u32) -> u64 {
        match self.mode {
            WarmupMode::Fixed => self.fixed_secs,
            WarmupMode::Scaled => {
                self.base_secs + (self.per_node_ms * u64::from(devnet_nodes)) / 1000
            }
        }
    }
}

/// Escalating per-phase deadlines for the post-bid fail-fast monitor
/// (env-overridable; see `wait_for_outcome`).
struct PhaseDeadlines {
    route_secs: u64,
    mpc_secs: u64,
    key_secs: u64,
}

impl PhaseDeadlines {
    fn from_env() -> Self {
        Self {
            route_secs: env_or("BENCH_ROUTE_DEADLINE_SECS", 180),
            mpc_secs: env_or("BENCH_MPC_DEADLINE_SECS", 300),
            key_secs: env_or("BENCH_KEY_DEADLINE_SECS", 90),
        }
    }
}

/// Metadata that is constant for the whole benchmark run (not per iteration).
struct RunMeta {
    machine: String,
    git_commit: String,
    veilid_commit: String,
    hop_count: usize,
}

fn env_or<T: std::str::FromStr>(key: &str, default: T) -> T {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_list<T: std::str::FromStr>(key: &str, default: Vec<T>) -> Vec<T> {
    std::env::var(key)
        .ok()
        .map(|v| {
            // Whitespace- or comma-separated ("3 5" or "3,5").
            v.split(|c: char| c.is_whitespace() || c == ',')
                .filter(|s| !s.is_empty())
                .filter_map(|s| s.parse().ok())
                .collect::<Vec<T>>()
        })
        .filter(|v| !v.is_empty())
        .unwrap_or(default)
}

// ── HeadlessParticipant ──────────────────────────────────────────────
// Copied from tests/e2e/helpers.rs with stderr piped (not inherited)
// so we can capture BENCH: lines.

struct HeadlessParticipant {
    child: tokio::process::Child,
    stdin: BufWriter<tokio::process::ChildStdin>,
    stdout: tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    stderr_lines: Arc<Mutex<Vec<String>>>,
    offset: u16,
    /// True when this participant was spawned over SSH on a remote host
    /// (`BENCH_REMOTE_HOSTS`). Remote children have no local `/proc` entry,
    /// so RSS telemetry is skipped for them, and cleanup relies solely on
    /// dropping the local `ssh` child rather than local pkill patterns.
    is_remote: bool,
}

impl HeadlessParticipant {
    /// Spawn a headless node. `hop_count` and `protocol_binary` are passed
    /// to the child's environment so its MPC route hop count and MP-SPDZ
    /// protocol binary are inherited deterministically from the harness run,
    /// rather than depending on whatever the child process happens to
    /// default to.
    ///
    /// When `remote` is configured and `offset` falls inside one of its host
    /// ranges, the node is spawned over SSH on that host instead of locally.
    async fn spawn(
        offset: u16,
        hop_count: usize,
        protocol_binary: &str,
        remote: Option<&RemoteConfig>,
    ) -> anyhow::Result<Self> {
        match remote.and_then(|r| r.resolve(offset).map(|host| (r, host))) {
            Some((remote_cfg, host)) => {
                Self::spawn_remote(offset, hop_count, protocol_binary, host, remote_cfg).await
            }
            None => Self::spawn_local(offset, hop_count, protocol_binary).await,
        }
    }

    /// Spawns a headless node as a direct local child process.
    async fn spawn_local(
        offset: u16,
        hop_count: usize,
        protocol_binary: &str,
    ) -> anyhow::Result<Self> {
        let binary_path = find_headless_binary()?;

        eprintln!(
            "[bench] Spawning headless node (offset={offset}) from {}",
            binary_path.display()
        );

        let mut cmd = tokio::process::Command::new(&binary_path);
        cmd.arg("--offset")
            .arg(offset.to_string())
            .env(config::MPC_ROUTE_HOP_COUNT_ENV, hop_count.to_string())
            .env(config::MPC_PROTOCOL_ENV, protocol_binary);

        Self::finish_spawn(cmd, offset, false).await
    }

    /// Spawns a headless node on a remote host over SSH. stdin/stdout/stderr
    /// are piped exactly like a local spawn - SSH forwards them
    /// transparently, so the JSON line protocol and `BENCH:` stderr capture
    /// both work unmodified over the SSH session. See `build_ssh_argv` for
    /// the exact argv/env this constructs.
    async fn spawn_remote(
        offset: u16,
        hop_count: usize,
        protocol_binary: &str,
        host: &RemoteHostRange,
        remote_cfg: &RemoteConfig,
    ) -> anyhow::Result<Self> {
        eprintln!(
            "[bench] Spawning headless node (offset={offset}) via ssh on {} from {}",
            host.user_host, remote_cfg.binary
        );

        let argv = build_ssh_argv(offset, hop_count, protocol_binary, host, remote_cfg);
        let mut cmd = tokio::process::Command::new("ssh");
        cmd.args(&argv);

        Self::finish_spawn(cmd, offset, true).await
    }

    /// Shared plumbing for both spawn paths: stdio wiring, the stderr drain
    /// task, and the `Ready` handshake.
    async fn finish_spawn(
        mut cmd: tokio::process::Command,
        offset: u16,
        is_remote: bool,
    ) -> anyhow::Result<Self> {
        let mut child = cmd
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()?;

        let child_stdin = child.stdin.take().expect("stdin should be piped");
        let child_stdout = child.stdout.take().expect("stdout should be piped");
        let child_stderr = child.stderr.take().expect("stderr should be piped");

        let stdin = BufWriter::new(child_stdin);
        let mut stdout = BufReader::new(child_stdout).lines();

        // Drain stderr in a background task; capture lines AND forward to our stderr.
        // CRITICAL: must be spawned BEFORE waiting for Ready, otherwise the child's
        // stderr buffer fills and blocks stdout writes.
        let stderr_lines: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let lines_clone = stderr_lines.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(child_stderr).lines();
            while let Ok(Some(line)) = reader.next_line().await {
                eprintln!("[node-{offset}] {line}");
                lines_clone.lock().unwrap().push(line);
            }
        });

        // Wait for Ready event
        let ready_line = tokio::time::timeout(Duration::from_secs(300), stdout.next_line())
            .await
            .map_err(|_| anyhow::anyhow!("Headless node {offset} did not emit Ready within 300s"))?
            .map_err(|e| anyhow::anyhow!("Failed to read Ready line: {e}"))?
            .ok_or_else(|| anyhow::anyhow!("Headless node {offset} stdout closed before Ready"))?;

        let ready: serde_json::Value = serde_json::from_str(&ready_line)?;
        let node_id = ready["node_id"].as_str().unwrap_or("unknown");
        eprintln!(
            "[bench] Node {offset} ready: node_id={}...",
            &node_id[..16.min(node_id.len())]
        );

        Ok(Self {
            child,
            stdin,
            stdout,
            stderr_lines,
            offset,
            is_remote,
        })
    }

    async fn send(&mut self, cmd: &serde_json::Value) -> anyhow::Result<serde_json::Value> {
        let line = serde_json::to_string(cmd)?;
        self.stdin.write_all(line.as_bytes()).await?;
        self.stdin.write_all(b"\n").await?;
        self.stdin.flush().await?;

        let resp_line = tokio::time::timeout(Duration::from_secs(600), self.stdout.next_line())
            .await
            .map_err(|_| anyhow::anyhow!("Command response timed out (600s)"))?
            .map_err(|e| anyhow::anyhow!("stdout read error: {e}"))?
            .ok_or_else(|| anyhow::anyhow!("stdout closed unexpectedly"))?;

        let resp: serde_json::Value = serde_json::from_str(&resp_line)?;
        if resp["status"] == "Err" {
            anyhow::bail!("{}", resp["message"].as_str().unwrap_or("unknown error"));
        }
        Ok(resp)
    }

    async fn wait_for_routes(
        &mut self,
        timeout_secs: u64,
        min_peers: usize,
        min_network_size: u32,
    ) -> anyhow::Result<()> {
        let resp = self
            .send(&serde_json::json!({
                "cmd": "WaitForRoutes",
                "timeout_secs": timeout_secs,
                "min_peers": min_peers,
                "min_network_size": min_network_size,
            }))
            .await?;
        if resp.get("status").and_then(|s| s.as_str()) == Some("Err") {
            anyhow::bail!(
                "{}",
                resp["message"].as_str().unwrap_or("route wait failed")
            );
        }
        Ok(())
    }

    async fn create_listing(
        &mut self,
        title: &str,
        content: &str,
        reserve_price: u64,
        duration_secs: u64,
    ) -> anyhow::Result<(String, String)> {
        let resp = self
            .send(&serde_json::json!({
                "cmd": "CreateListing",
                "title": title,
                "content": content,
                "reserve_price": reserve_price,
                "duration_secs": duration_secs,
            }))
            .await?;
        let data = &resp["data"];
        let listing_key = data["listing_key"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Missing listing_key"))?
            .to_string();
        let decryption_key = data["decryption_key"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Missing decryption_key"))?
            .to_string();
        Ok((listing_key, decryption_key))
    }

    async fn place_bid(&mut self, listing_key: &str, amount: u64) -> anyhow::Result<String> {
        let resp = self
            .send(&serde_json::json!({
                "cmd": "PlaceBid",
                "listing_key": listing_key,
                "amount": amount,
            }))
            .await?;
        bid_key_from_response(&resp)
    }

    async fn get_decryption_key(&mut self, listing_key: &str) -> anyhow::Result<Option<String>> {
        let resp = self
            .send(&serde_json::json!({
                "cmd": "GetDecryptionKey",
                "listing_key": listing_key,
            }))
            .await?;
        Ok(resp["data"]["key"].as_str().map(String::from))
    }

    async fn shutdown(&mut self) {
        let _ = self.send(&serde_json::json!({ "cmd": "Shutdown" })).await;
        let _ = tokio::time::timeout(Duration::from_secs(30), self.child.wait()).await;
        let _ = self.child.kill().await;
    }

    /// Drain and return all stderr lines captured so far. Destructive -
    /// only call this once the caller is done needing the full history.
    fn take_stderr_lines(&self) -> Vec<String> {
        std::mem::take(&mut *self.stderr_lines.lock().unwrap())
    }

    /// Non-destructive copy of the stderr lines captured so far, for polling
    /// BENCH: phase events while an iteration is still in progress (the full
    /// history is drained later via `take_stderr_lines`).
    fn stderr_lines_snapshot(&self) -> Vec<String> {
        self.stderr_lines.lock().unwrap().clone()
    }
}

impl Drop for HeadlessParticipant {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

// ── Binary resolution ────────────────────────────────────────────────

fn find_headless_binary() -> anyhow::Result<PathBuf> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidates = [
        manifest_dir.join("target/release/market-headless"),
        manifest_dir
            .parent()
            .and_then(|p| p.parent())
            .map(|p| p.join("target/release/market-headless"))
            .unwrap_or_default(),
        manifest_dir.join("target/debug/market-headless"),
        manifest_dir
            .parent()
            .and_then(|p| p.parent())
            .map(|p| p.join("target/debug/market-headless"))
            .unwrap_or_default(),
    ];
    candidates
        .iter()
        .find(|p| p.exists())
        .cloned()
        .ok_or_else(|| {
            anyhow::anyhow!(
                "market-headless binary not found. Build with: cargo build --release --bin market-headless\nSearched: {:?}",
                candidates.iter().map(|p| p.display().to_string()).collect::<Vec<_>>()
            )
        })
}

// ── Multi-host (SSH remote participants) ────────────────────────────
//
// `BENCH_REMOTE_HOSTS` lets participants be spawned on other machines over
// SSH instead of locally, joining the same (locally-hosted) devnet over
// Tailscale. This reuses exactly the ipspoof-over-tailscale mechanism
// documented in `market/join-tailnet.sh`: Veilid classifies Tailscale's
// 100.64.0.0/10 CGNAT range as non-global, so devnet nodes can't advertise
// real Tailscale addresses and get valid dial info. Instead every node
// (local or remote) keeps advertising the devnet's fake `1.2.3.X` addresses,
// and `libveilid_ipspoof` (LD_PRELOAD) transparently rewrites them to/from
// the devnet host's real Tailscale IP (`IPSPOOF_TARGET_IP`) at the socket
// layer. `join-tailnet.sh` does this for one interactive node; here we do it
// for however many of the harness's participant offsets land in a remote
// range.

/// One `user@host:first_offset-last_offset` entry from `BENCH_REMOTE_HOSTS`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RemoteHostRange {
    user_host: String,
    first_offset: u16,
    last_offset: u16,
}

impl RemoteHostRange {
    fn contains(&self, offset: u16) -> bool {
        (self.first_offset..=self.last_offset).contains(&offset)
    }
}

/// Parses `BENCH_REMOTE_HOSTS`: comma-separated `user@host:first-last`
/// entries, e.g. `broadcom@100.64.0.2:26-30,broadcom@100.64.0.3:31-35`.
fn parse_remote_hosts(spec: &str) -> anyhow::Result<Vec<RemoteHostRange>> {
    spec.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|entry| {
            let (user_host, range) = entry.rsplit_once(':').ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid BENCH_REMOTE_HOSTS entry '{entry}': expected user@host:first-last"
                )
            })?;
            let (first_str, last_str) = range.split_once('-').ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid BENCH_REMOTE_HOSTS entry '{entry}': offset range must be 'first-last'"
                )
            })?;
            let first_offset: u16 = first_str.parse().map_err(|e| {
                anyhow::anyhow!("Invalid first offset in BENCH_REMOTE_HOSTS entry '{entry}': {e}")
            })?;
            let last_offset: u16 = last_str.parse().map_err(|e| {
                anyhow::anyhow!("Invalid last offset in BENCH_REMOTE_HOSTS entry '{entry}': {e}")
            })?;
            if first_offset > last_offset {
                anyhow::bail!(
                    "Invalid BENCH_REMOTE_HOSTS entry '{entry}': first offset {first_offset} > last offset {last_offset}"
                );
            }
            Ok(RemoteHostRange {
                user_host: user_host.to_string(),
                first_offset,
                last_offset,
            })
        })
        .collect()
}

/// Finds which configured remote host (if any) owns `offset`.
fn resolve_remote_host(offset: u16, hosts: &[RemoteHostRange]) -> Option<&RemoteHostRange> {
    hosts.iter().find(|h| h.contains(offset))
}

/// Multi-host configuration, present only when `BENCH_REMOTE_HOSTS` is set.
#[derive(Debug)]
struct RemoteConfig {
    hosts: Vec<RemoteHostRange>,
    /// Remote absolute path to the `market-headless` binary
    /// (`BENCH_REMOTE_BINARY`; defaults to the same absolute path resolved
    /// locally - remote hosts are assumed to have an identical checkout
    /// layout, matching how `join-tailnet.sh` assumes a mirrored workspace).
    binary: String,
    /// Remote `MP_SPDZ_DIR` (`BENCH_REMOTE_MP_SPDZ_DIR`; defaults to
    /// whatever this run would use locally).
    mp_spdz_dir: String,
    /// Remote `libveilid_ipspoof` path for `LD_PRELOAD`
    /// (`BENCH_REMOTE_IPSPOOF`; defaults to the same path resolved locally
    /// for the playground's own `--ipspoof`).
    ipspoof: String,
    /// Devnet host's Tailscale IP, translated from the fake `1.2.3.X`
    /// addresses by libipspoof on the remote end (`IPSPOOF_TARGET_IP`; see
    /// `join-tailnet.sh`).
    devnet_host_ip: String,
}

impl RemoteConfig {
    /// Returns `Ok(None)` when `BENCH_REMOTE_HOSTS` is unset/empty (the
    /// common, local-only case). Fails fast with a clear message if remotes
    /// are configured but `BENCH_DEVNET_HOST_IP` is missing, or if any host
    /// range is malformed.
    fn from_env() -> anyhow::Result<Option<Self>> {
        let spec = match std::env::var("BENCH_REMOTE_HOSTS") {
            Ok(s) if !s.trim().is_empty() => s,
            _ => return Ok(None),
        };
        let hosts = parse_remote_hosts(&spec)?;

        let devnet_host_ip = std::env::var("BENCH_DEVNET_HOST_IP").map_err(|_| {
            anyhow::anyhow!(
                "BENCH_REMOTE_HOSTS is set but BENCH_DEVNET_HOST_IP is missing - remote \
                 participants need the devnet host's Tailscale IP for IPSPOOF_TARGET_IP \
                 (see market/join-tailnet.sh)"
            )
        })?;

        let binary = match std::env::var("BENCH_REMOTE_BINARY") {
            Ok(v) => v,
            Err(_) => find_headless_binary()?.display().to_string(),
        };
        let mp_spdz_dir = std::env::var("BENCH_REMOTE_MP_SPDZ_DIR")
            .or_else(|_| std::env::var(config::MP_SPDZ_DIR_ENV))
            .unwrap_or_else(|_| config::DEFAULT_MP_SPDZ_DIR.to_string());
        let ipspoof = std::env::var("BENCH_REMOTE_IPSPOOF")
            .unwrap_or_else(|_| playground_ipspoof_path().display().to_string());

        Ok(Some(Self {
            hosts,
            binary,
            mp_spdz_dir,
            ipspoof,
            devnet_host_ip,
        }))
    }

    fn resolve(&self, offset: u16) -> Option<&RemoteHostRange> {
        resolve_remote_host(offset, &self.hosts)
    }
}

/// Builds the argv for the `ssh` invocation used to spawn a remote
/// participant: `ssh -o BatchMode=yes user@host env VAR=... <binary>
/// --offset N`. Broken out as a pure function with fixed, documented env
/// ordering so it's unit-testable without actually spawning `ssh`.
fn build_ssh_argv(
    offset: u16,
    hop_count: usize,
    protocol_binary: &str,
    host: &RemoteHostRange,
    remote_cfg: &RemoteConfig,
) -> Vec<String> {
    vec![
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        host.user_host.clone(),
        "env".to_string(),
        format!("VEILID_NODE_OFFSET={offset}"),
        format!("MPC_PROTOCOL={protocol_binary}"),
        format!("MPC_ROUTE_HOP_COUNT={hop_count}"),
        format!("MP_SPDZ_DIR={}", remote_cfg.mp_spdz_dir),
        format!("LD_PRELOAD={}", remote_cfg.ipspoof),
        format!("IPSPOOF_TARGET_IP={}", remote_cfg.devnet_host_ip),
        remote_cfg.binary.clone(),
        "--offset".to_string(),
        offset.to_string(),
    ]
}

// ── Helpers: bid retry ────────────────────────────────────────────────

/// A PlaceBid response only counts as a placed bid if it carries a bid_key.
fn bid_key_from_response(resp: &serde_json::Value) -> anyhow::Result<String> {
    resp["data"]["bid_key"]
        .as_str()
        .map(String::from)
        .ok_or_else(|| anyhow::anyhow!("PlaceBid response missing bid_key: {resp}"))
}

/// Validation errors (out-of-range amount, re-bid, auction closed) are
/// permanent: retrying cannot succeed and could only mask the cause.
fn is_permanent_bid_error(e: &anyhow::Error) -> bool {
    let msg = e.to_string();
    msg.contains("Validation failed") || msg.contains("missing bid_key")
}

async fn place_bid_with_retry(
    node: &mut HeadlessParticipant,
    listing_key: &str,
    amount: u64,
    timeout_secs: u64,
) -> anyhow::Result<String> {
    let start = Instant::now();
    let max_wait = Duration::from_secs(timeout_secs);
    loop {
        match node.place_bid(listing_key, amount).await {
            Ok(key) => return Ok(key),
            Err(e) => {
                if is_permanent_bid_error(&e) || start.elapsed() > max_wait {
                    return Err(e);
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

// ── BENCH: line parsing ──────────────────────────────────────────────

/// Metrics parsed from a participant's captured `BENCH:` stderr lines.
/// Fields are `None`/empty when the corresponding phase event never
/// appeared - this is exactly the signal `wait_for_outcome` and
/// `deepest_seller_phase_reason` use to judge how far an iteration got.
#[derive(Default, Clone)]
struct BenchMetrics {
    route_exchange_secs: Option<f64>,
    synack_secs: Option<f64>,
    compile_secs: Option<f64>,
    mpc_wall_secs: Option<f64>,
    mpc_self_secs: Option<f64>,
    data_sent_mb: Option<f64>,
    rounds: Option<u64>,
    global_data_mb: Option<f64>,
    tunnel_bytes_sent: Option<u64>,
    tunnel_bytes_recv: Option<u64>,
    app_calls_sent: Option<u64>,
    /// A `mpc_failed` event was seen (MP-SPDZ exited non-zero / errored).
    mpc_failed: bool,
}

fn parse_bench_lines(lines: &[String]) -> BenchMetrics {
    let mut m = BenchMetrics::default();
    for line in lines {
        let Some(json_str) = line.split("BENCH: ").nth(1) else {
            continue;
        };
        // The BENCH: line may have trailing whitespace or tracing metadata; try to parse
        let Ok(v) = serde_json::from_str::<serde_json::Value>(json_str.trim()) else {
            continue;
        };
        match v["event"].as_str() {
            Some("phase") => match v["name"].as_str() {
                Some("route_exchange") => m.route_exchange_secs = v["secs"].as_f64(),
                Some("synack") => m.synack_secs = v["secs"].as_f64(),
                Some("compile") => m.compile_secs = v["secs"].as_f64(),
                _ => {}
            },
            Some("mpc_complete") => {
                m.mpc_wall_secs = v["mpc_wall_secs"].as_f64();
                m.mpc_self_secs = v["mpc_self_secs"].as_f64();
                m.data_sent_mb = v["data_sent_mb"].as_f64();
                m.rounds = v["rounds"].as_u64();
                m.global_data_mb = v["global_data_mb"].as_f64();
                m.tunnel_bytes_sent = v["tunnel_bytes_sent"].as_u64();
                m.tunnel_bytes_recv = v["tunnel_bytes_recv"].as_u64();
                m.app_calls_sent = v["app_calls_sent"].as_u64();
            }
            Some("mpc_failed") => m.mpc_failed = true,
            _ => {}
        }
    }
    m
}

/// Determine from a bidder node's stderr whether its MPC result handler
/// reported a win or a loss (log lines emitted by
/// `mpc_verification::handle_bidder_mpc_result`). Returns `None` when the
/// node never reached an MPC result.
fn extract_won_lost(lines: &[String]) -> Option<bool> {
    for line in lines {
        // Both winner paths: "I won - waiting for seller's challenge" and
        // "I won - answering seller challenge that arrived before our MPC
        // result" (the challenge was buffered and replayed).
        if line.contains("I won - ") {
            return Some(true);
        }
        if line.contains("I lost - cleaning up route manager") {
            return Some(false);
        }
    }
    None
}

// ── Failure classification ───────────────────────────────────────────

/// Deepest phase reached before a trial failed. Used verbatim as the CSV
/// `failure_reason` value (via `as_str`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureReason {
    Spawn,
    WaitRoutes,
    CreateListing,
    PlaceBid,
    RouteExchange,
    SynAck,
    Mpc,
    Verification,
    /// Key delivered, but the MPC output was wrong (the highest bidder's
    /// node logged a loss): `mpc_output_correct == false`.
    MpcOutput,
    KeyDelivery,
    /// Generic fallback for an inconclusive abort (e.g. the winner process
    /// died with no BENCH evidence at all, not even route_exchange) - used
    /// only when we truly can't attribute the failure to a specific phase.
    Timeout,
}

impl FailureReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Spawn => "spawn",
            Self::WaitRoutes => "wait_routes",
            Self::CreateListing => "create_listing",
            Self::PlaceBid => "place_bid",
            Self::RouteExchange => "route_exchange",
            Self::SynAck => "synack",
            Self::Mpc => "mpc",
            Self::Verification => "verification",
            Self::MpcOutput => "mpc_output",
            Self::KeyDelivery => "key_delivery",
            Self::Timeout => "timeout",
        }
    }
}

/// Judge the deepest phase the seller reached from its BENCH events, for
/// classifying an inconclusive failure (winner process died, or the
/// mpc-stage deadline elapsed and we need to tell synack vs mpc apart).
fn deepest_seller_phase_reason(m: &BenchMetrics) -> FailureReason {
    if m.mpc_failed {
        FailureReason::Mpc
    } else if m.mpc_wall_secs.is_some() {
        FailureReason::KeyDelivery
    } else if m.synack_secs.is_some() || m.compile_secs.is_some() {
        FailureReason::Mpc
    } else if m.route_exchange_secs.is_some() {
        FailureReason::SynAck
    } else {
        FailureReason::Timeout
    }
}

// ── Post-bid fail-fast monitor ───────────────────────────────────────

/// Outcome of `wait_for_outcome`, used to fill in the row's result fields.
struct MonitorOutcome {
    success: bool,
    failure_reason: Option<FailureReason>,
    /// Excludes the bidding window: computed relative to `t_deadline`, see
    /// `TrialRow::total_secs` docs.
    total_secs: f64,
    verify_key_secs: Option<f64>,
}

/// Poll for the winner's decryption key while enforcing escalating
/// per-phase deadlines, all measured relative to the moment their triggering
/// event appears (not cumulatively) - so a hang in any single phase aborts
/// within that phase's own deadline rather than the sum of all of them.
///
/// Stops as soon as either: the winner receives a key (success, or a
/// `Verification` failure if it doesn't match `expected_key`), or a phase
/// deadline is breached (a "mid-auction timeout" / "key polling" failure,
/// classified by the deepest BENCH phase event seen in the seller's stderr).
async fn wait_for_outcome(
    participants: &mut [HeadlessParticipant],
    winner_idx: usize,
    listing_key: &str,
    expected_key: &str,
    t_deadline: Instant,
    deadlines: &PhaseDeadlines,
) -> MonitorOutcome {
    enum Stage {
        RouteExchange,
        MpcComplete,
        KeyDelivery,
    }

    let poll_interval = Duration::from_millis(500);
    let mut stage = Stage::RouteExchange;
    let mut stage_deadline = t_deadline + Duration::from_secs(deadlines.route_secs);
    let mut mpc_complete_seen_at: Option<Instant> = None;

    loop {
        match participants[winner_idx]
            .get_decryption_key(listing_key)
            .await
        {
            Ok(Some(key)) => {
                let now = Instant::now();
                let success = key == expected_key;
                // Key delivery can complete faster than this monitor's poll
                // observes the seller's mpc_complete event. If the event is
                // present in the seller's stderr but was never *observed*
                // transitioning the stage machine, the verify/key phase was
                // below poll resolution: record 0.0 rather than missing.
                let verify_key_secs = mpc_complete_seen_at
                    .map(|t0| now.saturating_duration_since(t0).as_secs_f64())
                    .or_else(|| {
                        parse_bench_lines(&participants[0].stderr_lines_snapshot())
                            .mpc_wall_secs
                            .map(|_| 0.0)
                    });
                return MonitorOutcome {
                    success,
                    failure_reason: (!success).then_some(FailureReason::Verification),
                    total_secs: now.saturating_duration_since(t_deadline).as_secs_f64(),
                    verify_key_secs,
                };
            }
            Ok(None) => {}
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("Broken pipe") || msg.contains("stdout closed") {
                    eprintln!("[bench] Winner node died: {e}");
                    let seller_metrics =
                        parse_bench_lines(&participants[0].stderr_lines_snapshot());
                    let now = Instant::now();
                    return MonitorOutcome {
                        success: false,
                        failure_reason: Some(deepest_seller_phase_reason(&seller_metrics)),
                        total_secs: now.saturating_duration_since(t_deadline).as_secs_f64(),
                        verify_key_secs: None,
                    };
                }
                eprintln!("[bench] GetDecryptionKey error (retrying): {e}");
            }
        }

        let seller_metrics = parse_bench_lines(&participants[0].stderr_lines_snapshot());
        let now = Instant::now();

        // Fail fast: the seller's MP-SPDZ run errored, no key will follow.
        if seller_metrics.mpc_failed {
            return MonitorOutcome {
                success: false,
                failure_reason: Some(FailureReason::Mpc),
                total_secs: now.saturating_duration_since(t_deadline).as_secs_f64(),
                verify_key_secs: None,
            };
        }

        match stage {
            Stage::RouteExchange => {
                if seller_metrics.route_exchange_secs.is_some() {
                    stage = Stage::MpcComplete;
                    stage_deadline = now + Duration::from_secs(deadlines.mpc_secs);
                } else if now >= stage_deadline {
                    return MonitorOutcome {
                        success: false,
                        failure_reason: Some(FailureReason::RouteExchange),
                        total_secs: now.saturating_duration_since(t_deadline).as_secs_f64(),
                        verify_key_secs: None,
                    };
                }
            }
            Stage::MpcComplete => {
                if seller_metrics.mpc_wall_secs.is_some() {
                    mpc_complete_seen_at = Some(now);
                    stage = Stage::KeyDelivery;
                    stage_deadline = now + Duration::from_secs(deadlines.key_secs);
                } else if now >= stage_deadline {
                    return MonitorOutcome {
                        success: false,
                        failure_reason: Some(deepest_seller_phase_reason(&seller_metrics)),
                        total_secs: now.saturating_duration_since(t_deadline).as_secs_f64(),
                        verify_key_secs: None,
                    };
                }
            }
            Stage::KeyDelivery => {
                if now >= stage_deadline {
                    return MonitorOutcome {
                        success: false,
                        failure_reason: Some(FailureReason::KeyDelivery),
                        total_secs: now.saturating_duration_since(t_deadline).as_secs_f64(),
                        verify_key_secs: mpc_complete_seen_at
                            .map(|t0| now.saturating_duration_since(t0).as_secs_f64()),
                    };
                }
            }
        }

        tokio::time::sleep(poll_interval).await;
    }
}

// ── Telemetry ─────────────────────────────────────────────────────────

/// Read `VmHWM` (peak resident set size) for a process from `/proc/<pid>/status`, in MB.
fn read_vm_hwm_mb(pid: u32) -> Option<f64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kb: f64 = rest.trim().trim_end_matches("kB").trim().parse().ok()?;
            return Some(kb / 1024.0);
        }
    }
    None
}

/// Max `VmHWM` across all of the trial's *local* `market-headless` children.
/// Remote participants (spawned over SSH; see `BENCH_REMOTE_HOSTS`) have no
/// local `/proc/<pid>/status` to read - the child PID we hold is `ssh`'s, not
/// the remote process's - so they're skipped here entirely; an all-remote
/// trial simply leaves this CSV cell empty.
fn max_rss_mb(participants: &[HeadlessParticipant]) -> Option<f64> {
    participants
        .iter()
        .filter(|p| !p.is_remote)
        .filter_map(|p| p.child.id().and_then(read_vm_hwm_mb))
        .fold(None, |acc: Option<f64>, v| {
            Some(acc.map_or(v, |a| a.max(v)))
        })
}

/// 1-minute load average from `/proc/loadavg`.
fn load_avg_1m() -> f64 {
    std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| s.split_whitespace().next().map(str::to_string))
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0)
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// ── Git / host metadata ──────────────────────────────────────────────

fn short_hostname() -> String {
    // `hostname` is not installed on minimal systems (e.g. Arch without
    // inetutils); fall back to /etc/hostname, then `uname -n`.
    let from_cmd = |cmd: &str, args: &[&str]| {
        Command::new(cmd)
            .args(args)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    from_cmd("hostname", &["-s"])
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .or_else(|| from_cmd("uname", &["-n"]))
        .unwrap_or_else(|| "unknown".to_string())
}

fn short_git_commit(repo_dir: &Path) -> String {
    Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .current_dir(repo_dir)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string())
}

/// Search paths for veilid workspace binaries: submodule (Repos/veilid inside
/// dissertation) and standalone (~/Repos/veilid).
fn veilid_binary_candidates(name: &str) -> Vec<PathBuf> {
    let submodule_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("veilid");
    let home_dir = dirs::home_dir()
        .map(|h| h.join("Repos/veilid"))
        .unwrap_or_default();
    // Check ~/Repos/veilid first since it may have patches not in the submodule
    [&home_dir, &submodule_dir]
        .iter()
        .flat_map(|dir| {
            [
                dir.join(format!("target/release/{name}")),
                dir.join(format!("target/debug/{name}")),
            ]
        })
        .collect()
}

fn find_veilid_binary(name: &str, hint: &str) -> PathBuf {
    let candidates = veilid_binary_candidates(name);
    candidates
        .iter()
        .find(|p| p.exists())
        .cloned()
        .unwrap_or_else(|| {
            eprintln!(
                "[bench] {name} not found. {hint}\nSearched: {:?}",
                candidates
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
            );
            std::process::exit(1);
        })
}

/// Best-effort lookup used only for `veilid_commit` metadata; unlike
/// `find_veilid_binary` this never exits the process, since harnesses that
/// skip devnet management (`BENCH_SKIP_DEVNET_RESTART`) may have no local
/// veilid checkout to resolve at all.
fn find_veilid_binary_optional(name: &str) -> Option<PathBuf> {
    veilid_binary_candidates(name)
        .into_iter()
        .find(|p| p.exists())
}

/// Short HEAD commit of whichever veilid checkout supplied the binaries,
/// derived from the resolved binary's ancestor directory (binary lives at
/// `<repo>/target/{release,debug}/<name>`, so 3 ancestors up is the repo root).
fn veilid_commit() -> String {
    find_veilid_binary_optional("veilid-server")
        .or_else(|| find_veilid_binary_optional("veilid-playground"))
        .and_then(|bin| bin.ancestors().nth(3).map(Path::to_path_buf))
        .map(|repo| short_git_commit(&repo))
        .unwrap_or_else(|| "unknown".to_string())
}

/// Map a short protocol label (as used for the CSV `protocol` column and
/// pkill patterns) to the actual MP-SPDZ binary name expected by
/// `MPC_PROTOCOL`. Passes through values that already look like a binary
/// name (end in `.x`) or aren't recognized, so a caller who already knows
/// the exact binary name can just use it directly.
fn protocol_binary_name(label: &str) -> String {
    if label.ends_with(".x") {
        return label.to_string();
    }
    match label {
        "mascot" => "mascot-party.x".to_string(),
        "shamir" => "shamir-party.x".to_string(),
        "replicated-ring" | "replicated_ring" | "ring" => "replicated-ring-party.x".to_string(),
        other => format!("{other}-party.x"),
    }
}

fn playground_binary_path() -> PathBuf {
    find_veilid_binary(
        "veilid-playground",
        "Build with: cd Repos/veilid && cargo build --release -p veilid-playground",
    )
}

fn playground_ipspoof_path() -> PathBuf {
    find_veilid_binary(
        "libveilid_ipspoof.so",
        "Build with: cd Repos/veilid && cargo build --release -p veilid-ipspoof",
    )
}

/// `BENCH_VEILID_SERVER` overrides the devnet's veilid-server binary, e.g.
/// with a wrapper that adds `--log-directives net=debug,rpc=debug` so the
/// relay/hop nodes' side of a stall can be captured.
fn playground_veilid_server_path() -> PathBuf {
    if let Some(path) = std::env::var_os("BENCH_VEILID_SERVER") {
        return PathBuf::from(path);
    }
    find_veilid_binary(
        "veilid-server",
        "Build with: cd Repos/veilid && cargo build --release -p veilid-server",
    )
}

const PLAYGROUND_DATA_DIR: &str = "/tmp/veilid-playground-bench";
/// Per-participant bound on the wait for its own broadcast route.
const WAIT_ROUTES_TIMEOUT_SECS: u64 = 60;
/// Bound on the soft settle wait (peer routes visible, populated routing
/// table); all participants wait concurrently.
const NETWORK_SETTLE_TIMEOUT_SECS: u64 = 60;
const PLAYGROUND_BASE_PORT: u16 = 5150;

/// Start playground devnet with the given number of nodes.
/// Returns the child process handle. The caller must kill it when done.
fn playground_restart(desired_nodes: u32, warmup_secs: u64) -> anyhow::Result<std::process::Child> {
    let playground = playground_binary_path();
    let veilid_server = playground_veilid_server_path();
    let ipspoof = playground_ipspoof_path();

    eprintln!("[bench] Restarting playground devnet (desired size: {desired_nodes})...");

    // Kill any existing playground / veilid-server processes.
    // NOTE: exact comm-name match (-x), NOT -f: full-cmdline matching kills
    // the invoking shell whenever its command line mentions the pattern
    // (e.g. `MPC_PROTOCOL=mascot-party.x ... bench-auction` in a Makefile).
    let _ = Command::new("pkill")
        .args(["-9", "-x", "veilid-server"])
        .status();
    std::thread::sleep(Duration::from_millis(500));

    // Clean data dirs
    let _ = std::fs::remove_dir_all(PLAYGROUND_DATA_DIR);
    for offset in 0..60 {
        let _ = std::fs::remove_dir_all(format!("/tmp/market-headless-{offset}"));
    }
    if let Some(home) = dirs::home_dir() {
        for entry in std::fs::read_dir(home.join(".local/share"))
            .into_iter()
            .flatten()
            .flatten()
        {
            if entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.starts_with("smpc-auction-node-"))
            {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }

    // Start playground
    let child = Command::new(&playground)
        .args([
            "start",
            &desired_nodes.to_string(),
            "--base-port",
            &PLAYGROUND_BASE_PORT.to_string(),
            "--data-dir",
            PLAYGROUND_DATA_DIR,
            "--veilid-server",
            &veilid_server.display().to_string(),
            "--ipspoof",
            &ipspoof.display().to_string(),
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::inherit())
        .spawn()?;

    // Wait for all node ports to be connectable
    eprintln!("[bench] Waiting for {desired_nodes} playground nodes to be healthy...");
    let start = Instant::now();
    for i in 0..desired_nodes {
        let port = PLAYGROUND_BASE_PORT + i as u16;
        loop {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            if start.elapsed() > Duration::from_secs(60) {
                anyhow::bail!(
                    "Playground node {i} (port {port}) did not become healthy within 60s"
                );
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    eprintln!("[bench] Playground healthy ({desired_nodes} nodes). Warming up ({warmup_secs}s)...");
    std::thread::sleep(Duration::from_secs(warmup_secs));

    Ok(child)
}

// ── CSV row (v2 schema) ───────────────────────────────────────────────

/// One row of the v2 benchmark CSV. Every trial (success or failure)
/// produces exactly one of these, written from a single call site in
/// `main`.  Optional fields are left `None` (empty CSV cell) when the
/// corresponding phase was never reached.
struct TrialRow {
    timestamp: u64,
    machine: String,
    git_commit: String,
    veilid_commit: String,
    protocol: String,
    devnet_nodes: u32,
    num_parties: usize,
    iteration: usize,
    hop_count: usize,
    warm_devnet: bool,
    warmup_mode: String,
    auction_duration_secs: u64,
    success: bool,
    failure_reason: Option<String>,
    mpc_output_correct: Option<bool>,
    listing_secs: Option<f64>,
    route_exchange_secs: Option<f64>,
    synack_secs: Option<f64>,
    compile_secs: Option<f64>,
    mpc_wall_secs: Option<f64>,
    mpc_self_secs: Option<f64>,
    verify_key_secs: Option<f64>,
    /// Excludes the bidding window by design: `t_deadline` = the instant
    /// listing creation completed + `auction_duration_secs`; this field is
    /// `key-receipt-or-abort instant - t_deadline`, clamped to 0 for
    /// failures that happen before the deadline (spawn/wait_routes/
    /// create_listing/place_bid). It measures MPC-and-verification latency,
    /// not "how long the whole trial took wall-clock".
    total_secs: f64,
    data_sent_mb: Option<f64>,
    rounds: Option<u64>,
    global_data_mb: Option<f64>,
    tunnel_bytes_sent: Option<u64>,
    tunnel_bytes_recv: Option<u64>,
    app_calls_sent: Option<u64>,
    max_rss_mb: Option<f64>,
    load_avg_1m: f64,
}

impl TrialRow {
    fn new(
        meta: &RunMeta,
        cfg: &BenchConfig,
        devnet_nodes: u32,
        num_parties: usize,
        iteration: usize,
        protocol: &str,
    ) -> Self {
        Self {
            timestamp: unix_now(),
            machine: meta.machine.clone(),
            git_commit: meta.git_commit.clone(),
            veilid_commit: meta.veilid_commit.clone(),
            protocol: protocol.to_string(),
            devnet_nodes,
            num_parties,
            iteration,
            hop_count: meta.hop_count,
            warm_devnet: cfg.devnet_mode == DevnetMode::Warm,
            warmup_mode: cfg.warmup.mode.as_str().to_string(),
            auction_duration_secs: cfg.auction_duration_secs,
            success: false,
            failure_reason: None,
            mpc_output_correct: None,
            listing_secs: None,
            route_exchange_secs: None,
            synack_secs: None,
            compile_secs: None,
            mpc_wall_secs: None,
            mpc_self_secs: None,
            verify_key_secs: None,
            total_secs: 0.0,
            data_sent_mb: None,
            rounds: None,
            global_data_mb: None,
            tunnel_bytes_sent: None,
            tunnel_bytes_recv: None,
            app_calls_sent: None,
            max_rss_mb: None,
            load_avg_1m: 0.0,
        }
    }

    fn to_csv_line(&self) -> String {
        format!(
            "{ts},{machine},{git},{veilid},{protocol},{devnet},{parties},{iter},{hop},{warm},{warmup_mode},{dur},{success},{reason},{correct},\
             {listing},{route},{synack},{compile},{mpc_wall},{mpc_self},{verify_key},{total:.2},\
             {data_mb},{rounds},{global_mb},{tsent},{trecv},{calls},{rss},{load:.2}",
            ts = self.timestamp,
            machine = self.machine,
            git = self.git_commit,
            veilid = self.veilid_commit,
            protocol = self.protocol,
            devnet = self.devnet_nodes,
            parties = self.num_parties,
            iter = self.iteration,
            hop = self.hop_count,
            warm = self.warm_devnet,
            warmup_mode = self.warmup_mode,
            dur = self.auction_duration_secs,
            success = self.success,
            reason = self.failure_reason.as_deref().unwrap_or(""),
            correct = fmt_bool_opt(self.mpc_output_correct),
            listing = fmt_f64(self.listing_secs, 2),
            route = fmt_f64(self.route_exchange_secs, 2),
            synack = fmt_f64(self.synack_secs, 2),
            compile = fmt_f64(self.compile_secs, 2),
            mpc_wall = fmt_f64(self.mpc_wall_secs, 2),
            mpc_self = fmt_f64(self.mpc_self_secs, 2),
            verify_key = fmt_f64(self.verify_key_secs, 2),
            total = self.total_secs,
            data_mb = fmt_f64(self.data_sent_mb, 3),
            rounds = fmt_u64(self.rounds),
            global_mb = fmt_f64(self.global_data_mb, 3),
            tsent = fmt_u64(self.tunnel_bytes_sent),
            trecv = fmt_u64(self.tunnel_bytes_recv),
            calls = fmt_u64(self.app_calls_sent),
            rss = fmt_f64(self.max_rss_mb, 1),
            load = self.load_avg_1m,
        )
    }
}

fn fmt_f64(v: Option<f64>, decimals: usize) -> String {
    v.map(|x| format!("{x:.decimals$}")).unwrap_or_default()
}

fn fmt_u64(v: Option<u64>) -> String {
    v.map(|x| x.to_string()).unwrap_or_default()
}

fn fmt_bool_opt(v: Option<bool>) -> String {
    v.map(|b| b.to_string()).unwrap_or_default()
}

const CSV_HEADER: &str = "timestamp,machine,git_commit,veilid_commit,protocol,devnet_nodes,num_parties,iteration,hop_count,warm_devnet,warmup_mode,auction_duration_secs,success,failure_reason,mpc_output_correct,listing_secs,route_exchange_secs,synack_secs,compile_secs,mpc_wall_secs,mpc_self_secs,verify_key_secs,total_secs,data_sent_mb,rounds,global_data_mb,tunnel_bytes_sent,tunnel_bytes_recv,app_calls_sent,max_rss_mb,load_avg_1m";

fn append_csv_row(path: &PathBuf, row: &TrialRow) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let needs_header = !path.exists()
        || std::fs::metadata(path)
            .map(|m| m.len() == 0)
            .unwrap_or(true);

    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;

    if needs_header {
        writeln!(f, "{CSV_HEADER}")?;
    }
    writeln!(f, "{}", row.to_csv_line())?;

    Ok(())
}

// ── CSV resume support ──────────────────────────────────────────────

/// Run parameters that must match for a prior CSV row to count as "done":
/// rows from a different hop count, auction duration or devnet mode are a
/// different experiment and must not suppress this run's trials.
struct ResumeSlice {
    hop_count: usize,
    warm_devnet: bool,
    auction_duration_secs: u64,
}

impl ResumeSlice {
    fn new(meta: &RunMeta, cfg: &BenchConfig) -> Self {
        Self {
            hop_count: meta.hop_count,
            warm_devnet: cfg.devnet_mode == DevnetMode::Warm,
            auction_duration_secs: cfg.auction_duration_secs,
        }
    }

    /// v2 columns: hop_count=8, warm_devnet=9, auction_duration_secs=11.
    fn matches(&self, cols: &[&str]) -> bool {
        cols[8].parse::<usize>().ok() == Some(self.hop_count)
            && cols[9].parse::<bool>().ok() == Some(self.warm_devnet)
            && cols[11].parse::<u64>().ok() == Some(self.auction_duration_secs)
    }
}

/// Replicated-ring (`replicated-ring-party.x`) is fixed at exactly 3 parties.
fn protocol_supports_party_count(protocol_label: &str, parties: usize) -> bool {
    !protocol_binary_name(protocol_label).contains("replicated-ring") || parties == 3
}

/// Count completed iterations per (protocol, devnet_size, party_count) from existing CSV.
/// Returns a set of (devnet_size, party_count, iteration) tuples already done.
///
/// v2 column positions (zero-based, per `CSV_HEADER`): protocol=4,
/// devnet_nodes=5, num_parties=6, iteration=7, success=12, failure_reason=13.
/// A prior row only counts as "done" (skipped on resume) if it succeeded, or
/// failed at a phase other than spawn - a spawn failure usually signals a
/// transient environment problem (port collision, stale process, etc.)
/// rather than a real result, so those are always retried. The skip
/// granularity stays per-(devnet,parties,iteration), same as before; a
/// (devnet,parties) "cell" is implicitly complete once all of its
/// `0..iters` iterations have a qualifying row. Rows from a different
/// [`ResumeSlice`] (hop count, devnet mode, auction duration) never count.
fn load_completed_iterations(
    path: &PathBuf,
    protocol: &str,
    slice: &ResumeSlice,
) -> std::collections::HashSet<(u32, usize, usize)> {
    let mut done = std::collections::HashSet::new();
    let contents = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(_) => return done,
    };
    for line in contents.lines().skip(1) {
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() < 14 {
            continue;
        }
        if cols[4] != protocol || !slice.matches(&cols) {
            continue;
        }
        let (Ok(devnet), Ok(parties), Ok(iter)) = (
            cols[5].parse::<u32>(),
            cols[6].parse::<usize>(),
            cols[7].parse::<usize>(),
        ) else {
            continue;
        };
        let success = cols[12] == "true";
        let failure_reason = cols[13];
        if success || failure_reason != "spawn" {
            done.insert((devnet, parties, iter));
        }
    }
    done
}

// ── Main ─────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = BenchConfig::from_env();
    let mpc_protocol = std::env::var("BENCH_MPC_PROTOCOL").unwrap_or_else(|_| "mascot".into());
    let remote_cfg = RemoteConfig::from_env()?;

    let meta = RunMeta {
        machine: short_hostname(),
        git_commit: short_git_commit(&PathBuf::from(env!("CARGO_MANIFEST_DIR"))),
        veilid_commit: veilid_commit(),
        hop_count: config::mpc_route_hop_count(),
    };

    eprintln!("[bench] Veilid MPC Auction Benchmark");
    eprintln!(
        "[bench] party_counts={:?}, devnet_sizes={:?}, iters={}, protocol={}, hop_count={}, devnet_mode={:?}, warmup_mode={}, auction_duration={}s, out={}",
        cfg.party_counts,
        cfg.devnet_sizes,
        cfg.iters,
        mpc_protocol,
        meta.hop_count,
        cfg.devnet_mode,
        cfg.warmup.mode.as_str(),
        cfg.auction_duration_secs,
        cfg.out_path.display()
    );
    eprintln!(
        "[bench] machine={} git_commit={} veilid_commit={}",
        meta.machine, meta.git_commit, meta.veilid_commit
    );
    if let Some(ref rc) = remote_cfg {
        eprintln!(
            "[bench] Remote hosts configured: {} range(s), devnet_host_ip={}, remote_binary={}",
            rc.hosts.len(),
            rc.devnet_host_ip,
            rc.binary
        );
    }

    // Load already-completed iterations so we can resume
    let completed =
        load_completed_iterations(&cfg.out_path, &mpc_protocol, &ResumeSlice::new(&meta, &cfg));
    if !completed.is_empty() {
        eprintln!(
            "[bench] Resuming: found {} completed iterations in {}",
            completed.len(),
            cfg.out_path.display()
        );
    }

    // Track playground child process so we can kill/restart it, plus the
    // size it's currently running so BENCH_DEVNET_MODE=warm can tell whether
    // a restart is actually needed.
    let mut playground_child: Option<std::process::Child> = None;
    let mut running_devnet_size: Option<u32> = None;

    for &devnet_size in &cfg.devnet_sizes {
        for &parties in &cfg.party_counts {
            if parties < 3 {
                continue;
            }
            if !protocol_supports_party_count(&mpc_protocol, parties) {
                eprintln!("[bench] Skipping N={parties}: {mpc_protocol} supports only N=3");
                continue;
            }

            for iter in 0..cfg.iters {
                // Skip already-completed iterations
                if completed.contains(&(devnet_size, parties, iter)) {
                    eprintln!("[bench] Skipping devnet={devnet_size} N={parties} iter {}/{} (already done)", iter + 1, cfg.iters);
                    continue;
                }

                // Cold mode restarts before every iteration for clean routing
                // state; warm mode only restarts when devnet_size changes,
                // reusing the already-converged devnet across the rest of
                // the (protocol, party count, iteration) grid for that size.
                let needs_restart = !cfg.skip_devnet_restart
                    && (cfg.devnet_mode == DevnetMode::Cold
                        || running_devnet_size != Some(devnet_size));
                if needs_restart {
                    if let Some(ref mut child) = playground_child {
                        let _ = child.kill();
                        let _ = child.wait();
                    }
                    let warmup_secs = cfg.warmup.secs_for(devnet_size);
                    playground_child = Some(playground_restart(devnet_size, warmup_secs)?);
                    running_devnet_size = Some(devnet_size);
                }

                eprintln!(
                    "\n[bench] ===== devnet={devnet_size} N={parties} protocol={mpc_protocol} iter {}/{} =====",
                    iter + 1,
                    cfg.iters
                );

                let row = run_auction_iteration(
                    &cfg,
                    devnet_size,
                    parties,
                    iter,
                    &mpc_protocol,
                    &meta,
                    remote_cfg.as_ref(),
                )
                .await;

                if row.success {
                    eprintln!(
                        "[bench] Iteration succeeded (total_secs={:.1})",
                        row.total_secs
                    );
                } else {
                    eprintln!(
                        "[bench] Iteration FAILED: {} (total_secs={:.1})",
                        row.failure_reason.as_deref().unwrap_or("unknown"),
                        row.total_secs
                    );
                }

                if let Err(e) = append_csv_row(&cfg.out_path, &row) {
                    eprintln!("[bench] Failed to write CSV row: {e}");
                }
            }
        }
    }

    // Clean up playground if running
    if let Some(ref mut child) = playground_child {
        eprintln!("[bench] Stopping playground...");
        let _ = child.kill();
        let _ = child.wait();
        // SIGKILL gives the playground no chance to stop its veilid-server
        // children; reap them the same way playground_restart does, so a
        // finished run leaves no devnet behind.
        let _ = Command::new("pkill")
            .args(["-9", "-x", "veilid-server"])
            .status();
    }

    eprintln!(
        "\n[bench] Done. Results written to {}",
        cfg.out_path.display()
    );
    Ok(())
}

/// Aggregate final BENCH metrics across all participants into `row`, and
/// derive `mpc_output_correct` from the seller's parsed winner-party log
/// line. Always run once an iteration reaches the post-bid monitor
/// (success or failure), so a trial that failed partway through the MPC
/// flow still gets whatever partial phase timings it managed to emit.
///
/// mpc_wall/mpc_self = MAX across parties, tunnel bytes and app_calls_sent =
/// SUM across parties; route_exchange/synack/compile/data_sent_mb/rounds/
/// global_data_mb come from the seller (party 0) only.
fn apply_final_metrics(
    row: &mut TrialRow,
    participants: &mut [HeadlessParticipant],
    num_parties: usize,
) {
    let seller_lines = participants[0].take_stderr_lines();
    let seller_metrics = parse_bench_lines(&seller_lines);

    row.route_exchange_secs = seller_metrics.route_exchange_secs;
    row.synack_secs = seller_metrics.synack_secs;
    row.compile_secs = seller_metrics.compile_secs;
    row.data_sent_mb = seller_metrics.data_sent_mb;
    row.rounds = seller_metrics.rounds;
    row.global_data_mb = seller_metrics.global_data_mb;

    let mut mpc_wall_max = seller_metrics.mpc_wall_secs;
    let mut mpc_self_max = seller_metrics.mpc_self_secs;
    let mut tunnel_sent_total = seller_metrics.tunnel_bytes_sent;
    let mut tunnel_recv_total = seller_metrics.tunnel_bytes_recv;
    let mut app_calls_sent_total = seller_metrics.app_calls_sent;
    let mut winner_node_outcome: Option<bool> = None;

    for (idx, p) in participants.iter().enumerate().skip(1) {
        let lines = p.take_stderr_lines();
        // The last-spawned bidder places the highest bid, so the MPC output
        // is correct iff that node's own result handling logged a win.
        // (Party IDs are assigned by bid timestamp, which is nondeterministic
        // under concurrent bid placement, so the seller's winner-party-id log
        // line cannot be compared against a fixed expected index.)
        if idx == num_parties - 1 {
            winner_node_outcome = extract_won_lost(&lines);
        }
        let m = parse_bench_lines(&lines);
        if let Some(w) = m.mpc_wall_secs {
            mpc_wall_max = Some(mpc_wall_max.map_or(w, |cur: f64| cur.max(w)));
        }
        if let Some(s) = m.mpc_self_secs {
            mpc_self_max = Some(mpc_self_max.map_or(s, |cur: f64| cur.max(s)));
        }
        if let Some(b) = m.tunnel_bytes_sent {
            tunnel_sent_total = Some(tunnel_sent_total.unwrap_or(0) + b);
        }
        if let Some(b) = m.tunnel_bytes_recv {
            tunnel_recv_total = Some(tunnel_recv_total.unwrap_or(0) + b);
        }
        if let Some(a) = m.app_calls_sent {
            app_calls_sent_total = Some(app_calls_sent_total.unwrap_or(0) + a);
        }
    }

    row.mpc_wall_secs = mpc_wall_max;
    row.mpc_self_secs = mpc_self_max;
    row.tunnel_bytes_sent = tunnel_sent_total;
    row.tunnel_bytes_recv = tunnel_recv_total;
    row.app_calls_sent = app_calls_sent_total;

    row.mpc_output_correct = winner_node_outcome;
}

/// A trial only counts as a success if the MPC output was correct whenever
/// that is known (`mpc_output_correct == Some(false)` demotes it).
fn require_correct_mpc_output(row: &mut TrialRow) {
    if row.success && row.mpc_output_correct == Some(false) {
        row.success = false;
        row.failure_reason = Some(FailureReason::MpcOutput.as_str().to_string());
    }
}

#[allow(clippy::too_many_lines)]
async fn run_auction_iteration(
    cfg: &BenchConfig,
    devnet_nodes: u32,
    parties: usize,
    iter: usize,
    mpc_protocol: &str,
    meta: &RunMeta,
    remote: Option<&RemoteConfig>,
) -> TrialRow {
    let mut row = TrialRow::new(meta, cfg, devnet_nodes, parties, iter, mpc_protocol);
    let deadlines = PhaseDeadlines::from_env();
    let protocol_binary = protocol_binary_name(mpc_protocol);

    // Kill orphaned MPC/market-headless processes from previous iterations.
    // Local-only by design: remote participants (BENCH_REMOTE_HOSTS) are
    // torn down individually via HeadlessParticipant::Drop killing their ssh
    // child, not by pattern-matching process names on a remote host.
    // Exact comm-name match (-x), NOT -f: full-cmdline matching kills the
    // invoking shell whenever its own command line mentions a pattern (e.g.
    // `MPC_PROTOCOL=mascot-party.x`). The kernel comm name is truncated to
    // 15 chars, hence "replicated-ring" for replicated-ring-party.x.
    for name in [
        "mascot-party.x",
        "shamir-party.x",
        "replicated-ring",
        "market-headless",
    ] {
        let _ = Command::new("pkill").args(["-9", "-x", name]).status();
    }
    // Wait for processes to fully exit and release ports
    std::thread::sleep(Duration::from_millis(500));

    // Market nodes start after devnet nodes to avoid port/IP collisions
    let base_offset = devnet_nodes as u16;

    // Clean data dirs for this iteration's node offsets
    for offset in base_offset..(base_offset + parties as u16) {
        let _ = std::fs::remove_dir_all(format!("/tmp/market-headless-{offset}"));
    }

    'trial: {
        // Spawn all participants concurrently
        let offsets: Vec<u16> = (base_offset..base_offset + parties as u16).collect();
        let mut spawn_futs = Vec::with_capacity(parties);
        for &offset in &offsets {
            spawn_futs.push(HeadlessParticipant::spawn(
                offset,
                meta.hop_count,
                &protocol_binary,
                remote,
            ));
        }
        let spawn_results = futures::future::join_all(spawn_futs).await;
        let mut participants = Vec::with_capacity(parties);
        let mut spawn_failed = false;
        for result in spawn_results {
            match result {
                Ok(p) => participants.push(p),
                Err(e) => {
                    eprintln!("[bench] Spawn failed: {e}");
                    spawn_failed = true;
                }
            }
        }
        if spawn_failed {
            row.failure_reason = Some(FailureReason::Spawn.as_str().to_string());
            break 'trial;
        }

        // Hard requirement: every participant has a broadcast route.
        eprintln!("[bench] Waiting for routes...");
        let mut wait_routes_failed = false;
        for p in &mut participants {
            if let Err(e) = p.wait_for_routes(WAIT_ROUTES_TIMEOUT_SECS, 0, 0).await {
                eprintln!("[bench] WaitForRoutes failed: {e}");
                wait_routes_failed = true;
                break;
            }
        }
        if wait_routes_failed {
            row.failure_reason = Some(FailureReason::WaitRoutes.as_str().to_string());
            break 'trial;
        }
        // Settle (soft): give each participant time to read every other
        // participant's route from the master registry and to estimate at
        // least half the devnet. On a fresh devnet some (reader, record)
        // pairs take tens of seconds to become visible, and a node that
        // attached with a near-empty routing table needs time to fill it.
        // A participant still short after NETWORK_SETTLE_TIMEOUT_SECS runs
        // anyway (logged): the gate adds settle time, never failures, so the
        // trial itself shows whether the missing visibility mattered.
        let min_peers = participants.len() - 1;
        let min_network_size = devnet_nodes / 2;
        let settled =
            futures::future::join_all(participants.iter_mut().map(|p| {
                p.wait_for_routes(NETWORK_SETTLE_TIMEOUT_SECS, min_peers, min_network_size)
            }))
            .await;
        for e in settled.into_iter().filter_map(Result::err) {
            eprintln!("[bench] Proceeding before settling: {e}");
        }
        eprintln!("[bench] All routes ready");

        // Seller creates listing
        eprintln!("[bench] Seller creating listing...");
        let listing_start = Instant::now();
        let listing_result = participants[0]
            .create_listing(
                "Bench Item",
                "benchmark content payload",
                100,
                cfg.auction_duration_secs,
            )
            .await;
        row.listing_secs = Some(listing_start.elapsed().as_secs_f64());
        let (listing_key, expected_key) = match listing_result {
            Ok(v) => v,
            Err(e) => {
                eprintln!("[bench] CreateListing failed: {e}");
                row.failure_reason = Some(FailureReason::CreateListing.as_str().to_string());
                break 'trial;
            }
        };
        eprintln!(
            "[bench] Listing created: {}...",
            &listing_key[..20.min(listing_key.len())]
        );

        // t_deadline anchors total_secs (which excludes the bidding window)
        // and the post-bid escalating phase deadlines below.
        let t_deadline = Instant::now() + Duration::from_secs(cfg.auction_duration_secs);

        // Bidders place bids concurrently (sequential placement could overrun
        // the bidding window at high N).
        eprintln!("[bench] Placing bids concurrently...");
        let bid_futs: Vec<_> = participants[1..]
            .iter_mut()
            .enumerate()
            .map(|(i, bidder)| {
                let amount = 200 + i as u64;
                eprintln!("[bench] Bidder {} placing bid ({amount})...", bidder.offset);
                place_bid_with_retry(bidder, &listing_key, amount, 30)
            })
            .collect();
        let bid_results = futures::future::join_all(bid_futs).await;
        if let Some(e) = bid_results.into_iter().find_map(Result::err) {
            eprintln!("[bench] PlaceBid failed: {e}");
            row.failure_reason = Some(FailureReason::PlaceBid.as_str().to_string());
            row.total_secs = Instant::now()
                .saturating_duration_since(t_deadline)
                .as_secs_f64();
            break 'trial;
        }

        // The highest bidder is the last one (highest amount)
        let winner_idx = parties - 1;

        eprintln!("[bench] Monitoring MPC progress (fail-fast escalating deadlines)...");
        let outcome = wait_for_outcome(
            &mut participants,
            winner_idx,
            &listing_key,
            &expected_key,
            t_deadline,
            &deadlines,
        )
        .await;

        row.success = outcome.success;
        row.failure_reason = outcome.failure_reason.map(|r| r.as_str().to_string());
        row.total_secs = outcome.total_secs;
        row.verify_key_secs = outcome.verify_key_secs;

        // Read RSS before shutdown while the children are still alive.
        row.max_rss_mb = max_rss_mb(&participants);

        // Shutdown all participants
        for p in &mut participants {
            p.shutdown().await;
        }

        apply_final_metrics(&mut row, &mut participants, parties);
        require_correct_mpc_output(&mut row);
    }

    row.timestamp = unix_now();
    row.load_avg_1m = load_avg_1m();
    row
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_meta() -> RunMeta {
        RunMeta {
            machine: "test-host".to_string(),
            git_commit: "abc1234".to_string(),
            veilid_commit: "def5678".to_string(),
            hop_count: 1,
        }
    }

    fn sample_cfg() -> BenchConfig {
        BenchConfig {
            party_counts: vec![3],
            devnet_sizes: vec![20],
            iters: 1,
            auction_duration_secs: 15,
            out_path: PathBuf::from("/tmp/unused.csv"),
            skip_devnet_restart: true,
            devnet_mode: DevnetMode::Cold,
            warmup: WarmupConfig {
                mode: WarmupMode::Fixed,
                fixed_secs: 0,
                base_secs: 10,
                per_node_ms: 500,
            },
        }
    }

    #[test]
    fn csv_header_field_count_matches_row() {
        let header_fields = CSV_HEADER.split(',').count();
        let row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 0, "mascot");
        let row_fields = row.to_csv_line().split(',').count();
        assert_eq!(header_fields, row_fields);
    }

    #[test]
    fn failed_row_leaves_optional_fields_empty() {
        let mut row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 0, "mascot");
        row.failure_reason = Some(FailureReason::RouteExchange.as_str().to_string());
        let line = row.to_csv_line();
        let cols: Vec<&str> = line.split(',').collect();
        assert_eq!(cols[12], "false"); // success
        assert_eq!(cols[13], "route_exchange"); // failure_reason
        assert_eq!(cols[14], ""); // mpc_output_correct empty
        assert_eq!(cols[16], ""); // route_exchange_secs empty (never populated here)
        assert_eq!(cols[29], ""); // max_rss_mb empty
    }

    #[test]
    fn successful_row_formats_numeric_fields() {
        let mut row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 5, 2, "mascot");
        row.success = true;
        row.route_exchange_secs = Some(1.5);
        row.mpc_wall_secs = Some(12.345);
        row.tunnel_bytes_sent = Some(4096);
        row.total_secs = 3.2;
        let line = row.to_csv_line();
        let cols: Vec<&str> = line.split(',').collect();
        assert_eq!(cols.len(), CSV_HEADER.split(',').count());
        assert_eq!(cols[12], "true");
        assert_eq!(cols[16], "1.50");
        assert_eq!(cols[19], "12.35"); // 2-decimal rounding of mpc_wall_secs
        assert_eq!(cols[22], "3.20"); // total_secs
        assert_eq!(cols[26], "4096"); // tunnel_bytes_sent
    }

    #[test]
    fn deepest_phase_reason_prioritizes_latest_stage() {
        let mut m = BenchMetrics::default();
        assert_eq!(deepest_seller_phase_reason(&m), FailureReason::Timeout);
        m.route_exchange_secs = Some(1.0);
        assert_eq!(deepest_seller_phase_reason(&m), FailureReason::SynAck);
        m.synack_secs = Some(1.0);
        assert_eq!(deepest_seller_phase_reason(&m), FailureReason::Mpc);
        m.mpc_wall_secs = Some(1.0);
        assert_eq!(deepest_seller_phase_reason(&m), FailureReason::KeyDelivery);
    }

    #[test]
    fn mpc_failed_event_attributes_failure_to_mpc() {
        let lines = vec![
            r#"INFO BENCH: {"event":"phase","name":"compile","secs":0.10}"#.to_string(),
            r#"INFO BENCH: {"event":"mpc_failed","party_id":0,"mpc_wall_secs":3.00}"#.to_string(),
        ];
        let m = parse_bench_lines(&lines);
        assert!(m.mpc_failed);
        assert!(m.mpc_wall_secs.is_none(), "no mpc_complete was emitted");
        assert_eq!(deepest_seller_phase_reason(&m), FailureReason::Mpc);
    }

    #[test]
    fn mpc_complete_null_metrics_become_empty_csv_cells() {
        let lines = vec![
            r#"BENCH: {"event":"mpc_complete","party_id":0,"mpc_wall_secs":4.00,"mpc_self_secs":null,"data_sent_mb":null,"rounds":null,"global_data_mb":null,"tunnel_bytes_sent":1,"tunnel_bytes_recv":2,"app_calls_sent":3,"app_calls_recv":4}"#.to_string(),
        ];
        let m = parse_bench_lines(&lines);
        assert_eq!(m.mpc_wall_secs, Some(4.0));
        assert!(m.mpc_self_secs.is_none() && m.rounds.is_none() && m.data_sent_mb.is_none());

        let mut row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 0, "mascot");
        row.mpc_self_secs = m.mpc_self_secs;
        row.rounds = m.rounds;
        let line = row.to_csv_line();
        let cols: Vec<&str> = line.split(',').collect();
        assert_eq!(cols[20], ""); // mpc_self_secs
        assert_eq!(cols[24], ""); // rounds
    }

    #[test]
    fn extract_won_lost_detects_mpc_result_lines() {
        let won = vec![
            "noise".to_string(),
            "2026-01-01T00:00:00Z INFO I won - waiting for seller's challenge (WinnerDecryptionRequest)".to_string(),
        ];
        assert_eq!(extract_won_lost(&won), Some(true));
        let won_early = vec![
            "INFO I won - answering seller challenge that arrived before our MPC result"
                .to_string(),
        ];
        assert_eq!(extract_won_lost(&won_early), Some(true));
        let lost = vec!["INFO I lost - cleaning up route manager".to_string()];
        assert_eq!(extract_won_lost(&lost), Some(false));
        assert_eq!(extract_won_lost(&["no marker".to_string()]), None);
    }

    #[test]
    fn protocol_binary_name_maps_known_labels() {
        assert_eq!(protocol_binary_name("mascot"), "mascot-party.x");
        assert_eq!(protocol_binary_name("shamir"), "shamir-party.x");
        assert_eq!(protocol_binary_name("ring"), "replicated-ring-party.x");
        assert_eq!(protocol_binary_name("mascot-party.x"), "mascot-party.x");
    }

    #[test]
    fn load_completed_iterations_skips_spawn_failures() {
        let dir =
            std::env::temp_dir().join(format!("bench-test-{}-{}", std::process::id(), line!()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("resume.csv");

        let mut spawn_fail_row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 0, "mascot");
        spawn_fail_row.failure_reason = Some(FailureReason::Spawn.as_str().to_string());

        let mut route_fail_row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 1, "mascot");
        route_fail_row.failure_reason = Some(FailureReason::RouteExchange.as_str().to_string());

        let mut success_row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 2, "mascot");
        success_row.success = true;

        let contents = format!(
            "{CSV_HEADER}\n{}\n{}\n{}\n",
            spawn_fail_row.to_csv_line(),
            route_fail_row.to_csv_line(),
            success_row.to_csv_line()
        );
        std::fs::write(&path, contents).unwrap();

        let slice = ResumeSlice::new(&sample_meta(), &sample_cfg());
        let done = load_completed_iterations(&path, "mascot", &slice);
        assert!(
            !done.contains(&(20, 3, 0)),
            "spawn failure should be retried"
        );
        assert!(
            done.contains(&(20, 3, 1)),
            "non-spawn failure should be skipped"
        );
        assert!(done.contains(&(20, 3, 2)), "success should be skipped");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_completed_iterations_ignores_rows_from_other_slices() {
        let dir =
            std::env::temp_dir().join(format!("bench-test-{}-{}", std::process::id(), line!()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("resume.csv");

        let mut hop2_meta = sample_meta();
        hop2_meta.hop_count = 2;
        let mut long_cfg = sample_cfg();
        long_cfg.auction_duration_secs = 60;
        let mut warm_cfg = sample_cfg();
        warm_cfg.devnet_mode = DevnetMode::Warm;

        let mut rows = Vec::new();
        for (iter, (meta, cfg)) in [
            (hop2_meta, sample_cfg()),
            (sample_meta(), long_cfg),
            (sample_meta(), warm_cfg),
            (sample_meta(), sample_cfg()),
        ]
        .into_iter()
        .enumerate()
        {
            let mut row = TrialRow::new(&meta, &cfg, 20, 3, iter, "mascot");
            row.success = true;
            rows.push(row.to_csv_line());
        }
        std::fs::write(&path, format!("{CSV_HEADER}\n{}\n", rows.join("\n"))).unwrap();

        let slice = ResumeSlice::new(&sample_meta(), &sample_cfg());
        let done = load_completed_iterations(&path, "mascot", &slice);
        assert!(
            !done.contains(&(20, 3, 0)),
            "hop_count=2 row must not count"
        );
        assert!(
            !done.contains(&(20, 3, 1)),
            "different duration must not count"
        );
        assert!(
            !done.contains(&(20, 3, 2)),
            "warm row must not count for cold run"
        );
        assert!(done.contains(&(20, 3, 3)), "matching slice counts");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replicated_ring_only_runs_three_parties() {
        assert!(protocol_supports_party_count("ring", 3));
        assert!(!protocol_supports_party_count("ring", 4));
        assert!(!protocol_supports_party_count(
            "replicated-ring-party.x",
            10
        ));
        assert!(protocol_supports_party_count("mascot", 10));
        assert!(protocol_supports_party_count("shamir", 5));
    }

    #[test]
    fn place_bid_requires_bid_key() {
        let ok = serde_json::json!({"status": "Ok", "data": {"bid_key": "VLD0:abc"}});
        assert_eq!(bid_key_from_response(&ok).unwrap(), "VLD0:abc");
        let missing = serde_json::json!({"status": "Ok", "data": {"bid_key": null}});
        let err = bid_key_from_response(&missing).unwrap_err();
        assert!(is_permanent_bid_error(&err));
        assert!(is_permanent_bid_error(&anyhow::anyhow!(
            "Validation failed: A bid has already been placed"
        )));
        assert!(!is_permanent_bid_error(&anyhow::anyhow!(
            "Not found: Listing"
        )));
    }

    #[test]
    fn wrong_mpc_output_is_not_a_success() {
        let mut row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 0, "mascot");
        row.success = true;
        row.mpc_output_correct = Some(false);
        require_correct_mpc_output(&mut row);
        assert!(!row.success);
        assert_eq!(row.failure_reason.as_deref(), Some("mpc_output"));

        // Unknown correctness (None) leaves a success alone.
        let mut unknown = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 0, "mascot");
        unknown.success = true;
        require_correct_mpc_output(&mut unknown);
        assert!(unknown.success);
    }

    // ── Warm devnet / scaled warmup ──────────────────────────────────

    #[test]
    fn warmup_config_scaled_formula_grows_with_devnet_size() {
        let cfg = WarmupConfig {
            mode: WarmupMode::Scaled,
            fixed_secs: 999, // must be ignored in Scaled mode
            base_secs: 10,
            per_node_ms: 500,
        };
        assert_eq!(cfg.secs_for(0), 10);
        assert_eq!(cfg.secs_for(20), 10 + 10); // 10 + 500ms*20/1000 = 20
        assert_eq!(cfg.secs_for(60), 10 + 30); // 10 + 500ms*60/1000 = 40
    }

    #[test]
    fn warmup_config_fixed_mode_ignores_devnet_size() {
        let cfg = WarmupConfig {
            mode: WarmupMode::Fixed,
            fixed_secs: 42,
            base_secs: 10,
            per_node_ms: 500,
        };
        assert_eq!(cfg.secs_for(0), 42);
        assert_eq!(cfg.secs_for(60), 42);
    }

    #[test]
    fn trial_row_reflects_warm_devnet_and_warmup_mode_from_cfg() {
        let mut cfg = sample_cfg();
        cfg.devnet_mode = DevnetMode::Warm;
        cfg.warmup.mode = WarmupMode::Scaled;

        let row = TrialRow::new(&sample_meta(), &cfg, 20, 3, 0, "mascot");
        let line = row.to_csv_line();
        let cols: Vec<&str> = line.split(',').collect();
        assert_eq!(cols[9], "true"); // warm_devnet
        assert_eq!(cols[10], "scaled"); // warmup_mode

        // Default (cold/fixed) sample_cfg produces the original defaults.
        let default_row = TrialRow::new(&sample_meta(), &sample_cfg(), 20, 3, 0, "mascot");
        let default_line = default_row.to_csv_line();
        let default_cols: Vec<&str> = default_line.split(',').collect();
        assert_eq!(default_cols[9], "false");
        assert_eq!(default_cols[10], "fixed");
    }

    // ── Multi-host (SSH remote participants) ─────────────────────────

    /// Serializes tests that mutate remote-hosts env vars (BENCH_REMOTE_*,
    /// BENCH_DEVNET_HOST_IP) - these keys are only touched here.
    static REMOTE_ENV_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn clear_remote_env() {
        std::env::remove_var("BENCH_REMOTE_HOSTS");
        std::env::remove_var("BENCH_DEVNET_HOST_IP");
        std::env::remove_var("BENCH_REMOTE_BINARY");
        std::env::remove_var("BENCH_REMOTE_MP_SPDZ_DIR");
        std::env::remove_var("BENCH_REMOTE_IPSPOOF");
    }

    #[test]
    fn remote_host_range_contains_is_inclusive_at_boundaries() {
        let range = RemoteHostRange {
            user_host: "broadcom@100.64.0.2".to_string(),
            first_offset: 26,
            last_offset: 30,
        };
        assert!(!range.contains(25));
        assert!(range.contains(26));
        assert!(range.contains(28));
        assert!(range.contains(30));
        assert!(!range.contains(31));
    }

    #[test]
    fn resolve_remote_host_maps_offset_to_correct_range() {
        let hosts = vec![
            RemoteHostRange {
                user_host: "broadcom@100.64.0.2".to_string(),
                first_offset: 20,
                last_offset: 25,
            },
            RemoteHostRange {
                user_host: "broadcom@100.64.0.3".to_string(),
                first_offset: 26,
                last_offset: 30,
            },
        ];
        assert_eq!(
            resolve_remote_host(22, &hosts).map(|h| h.user_host.as_str()),
            Some("broadcom@100.64.0.2")
        );
        assert_eq!(
            resolve_remote_host(28, &hosts).map(|h| h.user_host.as_str()),
            Some("broadcom@100.64.0.3")
        );
        assert_eq!(resolve_remote_host(19, &hosts), None);
        assert_eq!(resolve_remote_host(31, &hosts), None);
    }

    #[test]
    fn parse_remote_hosts_parses_multiple_entries() {
        let hosts =
            parse_remote_hosts("broadcom@100.64.0.2:26-30,broadcom@100.64.0.3:31-35").unwrap();
        assert_eq!(hosts.len(), 2);
        assert_eq!(hosts[0].user_host, "broadcom@100.64.0.2");
        assert_eq!(hosts[0].first_offset, 26);
        assert_eq!(hosts[0].last_offset, 30);
        assert_eq!(hosts[1].user_host, "broadcom@100.64.0.3");
        assert_eq!(hosts[1].first_offset, 31);
        assert_eq!(hosts[1].last_offset, 35);
    }

    #[test]
    fn parse_remote_hosts_rejects_malformed_entries() {
        assert!(parse_remote_hosts("broadcom@100.64.0.2").is_err()); // no range
        assert!(parse_remote_hosts("broadcom@100.64.0.2:26").is_err()); // no dash
        assert!(parse_remote_hosts("broadcom@100.64.0.2:x-30").is_err()); // bad number
        assert!(parse_remote_hosts("broadcom@100.64.0.2:30-26").is_err()); // first > last
    }

    #[test]
    fn build_ssh_argv_has_deterministic_env_ordering() {
        let host = RemoteHostRange {
            user_host: "broadcom@100.64.0.2".to_string(),
            first_offset: 26,
            last_offset: 30,
        };
        let remote_cfg = RemoteConfig {
            hosts: vec![host.clone()],
            binary: "/home/broadcom/Repos/dissertationapp/market/target/release/market-headless"
                .to_string(),
            mp_spdz_dir: "/home/broadcom/Repos/MP-SPDZ".to_string(),
            ipspoof: "/home/broadcom/Repos/veilid/target/release/libveilid_ipspoof.so".to_string(),
            devnet_host_ip: "100.64.0.1".to_string(),
        };

        let argv = build_ssh_argv(26, 2, "mascot-party.x", &host, &remote_cfg);

        assert_eq!(
            argv,
            vec![
                "-o".to_string(),
                "BatchMode=yes".to_string(),
                "broadcom@100.64.0.2".to_string(),
                "env".to_string(),
                "VEILID_NODE_OFFSET=26".to_string(),
                "MPC_PROTOCOL=mascot-party.x".to_string(),
                "MPC_ROUTE_HOP_COUNT=2".to_string(),
                "MP_SPDZ_DIR=/home/broadcom/Repos/MP-SPDZ".to_string(),
                "LD_PRELOAD=/home/broadcom/Repos/veilid/target/release/libveilid_ipspoof.so"
                    .to_string(),
                "IPSPOOF_TARGET_IP=100.64.0.1".to_string(),
                "/home/broadcom/Repos/dissertationapp/market/target/release/market-headless"
                    .to_string(),
                "--offset".to_string(),
                "26".to_string(),
            ]
        );
    }

    #[test]
    fn remote_config_from_env_returns_none_without_hosts() {
        let _guard = REMOTE_ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_remote_env();

        let result = RemoteConfig::from_env().unwrap();
        assert!(result.is_none());

        clear_remote_env();
    }

    #[test]
    fn remote_config_from_env_requires_devnet_host_ip() {
        let _guard = REMOTE_ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_remote_env();
        std::env::set_var("BENCH_REMOTE_HOSTS", "broadcom@100.64.0.2:26-30");

        // Missing BENCH_DEVNET_HOST_IP -> fail fast with a clear error.
        let err = RemoteConfig::from_env().unwrap_err();
        assert!(
            err.to_string().contains("BENCH_DEVNET_HOST_IP"),
            "error should mention the missing var: {err}"
        );

        // Providing it (plus explicit overrides so we don't depend on the
        // local market-headless binary being built) succeeds.
        std::env::set_var("BENCH_DEVNET_HOST_IP", "100.64.0.1");
        std::env::set_var("BENCH_REMOTE_BINARY", "/remote/market-headless");
        std::env::set_var("BENCH_REMOTE_MP_SPDZ_DIR", "/remote/MP-SPDZ");
        std::env::set_var("BENCH_REMOTE_IPSPOOF", "/remote/libveilid_ipspoof.so");

        let remote = RemoteConfig::from_env().unwrap().expect("should be Some");
        assert_eq!(remote.devnet_host_ip, "100.64.0.1");
        assert_eq!(remote.binary, "/remote/market-headless");
        assert_eq!(remote.mp_spdz_dir, "/remote/MP-SPDZ");
        assert_eq!(remote.ipspoof, "/remote/libveilid_ipspoof.so");
        assert_eq!(remote.hosts.len(), 1);

        clear_remote_env();
    }
}
