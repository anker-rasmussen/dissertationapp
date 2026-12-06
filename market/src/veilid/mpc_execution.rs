//! MP-SPDZ program compilation, process spawning, and output parsing.

use std::os::unix::io::AsRawFd;
use std::process::Stdio;
use tokio::process::Command;
use tracing::{error, info};

use super::mpc::MpcTunnelProxy;
use crate::error::{MarketError, MarketResult};

/// Resolve the MP-SPDZ protocol binary from env or default.
///
/// Default is `mascot-party.x` (dishonest majority, malicious security, N >= 2).
/// Override via `MPC_PROTOCOL` env var.
fn resolve_protocol(_: usize) -> String {
    std::env::var(crate::config::MPC_PROTOCOL_ENV)
        .unwrap_or_else(|_| crate::config::DEFAULT_MPC_PROTOCOL.to_string())
}

/// Compile-flag variant of `auction_n` for a protocol binary: ring protocols
/// need `-R 64`, field protocols (mascot, shamir, ...) share one compilation.
/// Returns the `compile.py -o` output prefix and the extra compile flags.
fn compile_variant(protocol_binary: &str) -> (&'static str, &'static [&'static str]) {
    if protocol_binary.contains("ring") {
        ("ring64", &["-R", "64"])
    } else {
        ("field", &[])
    }
}

/// Compiled program name (`<variant>-auction_n-<N>`, as produced by
/// `compile.py -o <variant> auction_n -- <N>`). Keyed by compile flags so a
/// ring (`-R 64`) schedule is never reused for a field protocol or vice versa.
pub(crate) fn compiled_program_name(protocol_binary: &str, num_parties: usize) -> String {
    let (variant, _) = compile_variant(protocol_binary);
    format!("{variant}-auction_n-{num_parties}")
}

/// Arguments to `compile.py` for the given protocol binary and party count.
fn compile_args(protocol_binary: &str, num_parties: usize) -> Vec<String> {
    let (variant, flags) = compile_variant(protocol_binary);
    let mut args: Vec<String> = flags.iter().map(ToString::to_string).collect();
    args.extend(["-o".to_string(), variant.to_string()]);
    args.extend([
        "auction_n".to_string(),
        "--".to_string(),
        num_parties.to_string(),
    ]);
    args
}

/// Compile the MPC program for the given number of parties using MP-SPDZ's `compile.py`.
///
/// Uses a filesystem lock to prevent concurrent compilation because multiple market nodes
/// on the same machine share the MP-SPDZ directory and would otherwise race on
/// `Programs/Schedules/<variant>-auction_n-N.sch`, causing
/// `Fatal error: Error reading Programs/Schedules/<variant>-auction_n-N.sch`.
///
/// Skips compilation entirely if the schedule file already exists (the auction_n
/// program is static, so recompilation is unnecessary). The schedule name
/// encodes the compile flags (see [`compiled_program_name`]).
pub(crate) async fn compile_mpc_program(mp_spdz_dir: &str, num_parties: usize) -> MarketResult<()> {
    let protocol_binary = resolve_protocol(num_parties);
    let program_name = compiled_program_name(&protocol_binary, num_parties);
    let schedule_path = format!("{mp_spdz_dir}/Programs/Schedules/{program_name}.sch");

    // Fast path: already compiled
    if std::path::Path::new(&schedule_path).exists() {
        info!(
            "MPC schedule already compiled for {} parties, skipping compilation",
            num_parties
        );
        return Ok(());
    }

    // Acquire a filesystem lock so only one process compiles at a time
    let lock_path = format!("{mp_spdz_dir}/Programs/Schedules/.compile-{program_name}.lock");
    let lock_file = std::fs::File::create(&lock_path)
        .map_err(|e| MarketError::Process(format!("Failed to create compile lock file: {e}")))?;

    let fd = lock_file.as_raw_fd();
    // Block until we acquire an exclusive lock
    let lock_result =
        tokio::task::spawn_blocking(move || unsafe { libc::flock(fd, libc::LOCK_EX) })
            .await
            .map_err(|e| MarketError::Process(format!("Lock task panicked: {e}")))?;
    if lock_result != 0 {
        return Err(MarketError::Process(format!(
            "Failed to acquire compile lock: {}",
            std::io::Error::last_os_error()
        )));
    }

    // Re-check after acquiring lock since another process may have compiled while we waited
    if std::path::Path::new(&schedule_path).exists() {
        info!(
            "MPC schedule compiled by another process for {} parties, skipping",
            num_parties
        );
        return Ok(());
    }

    info!(
        "Compiling {} for {} parties (binary={})...",
        program_name, num_parties, protocol_binary
    );

    let mut cmd = Command::new(format!("{mp_spdz_dir}/compile.py"));
    cmd.current_dir(mp_spdz_dir);
    cmd.args(compile_args(&protocol_binary, num_parties));

    let compile_output = cmd.output().await;

    // Lock is released when lock_file is dropped (end of function)

    match compile_output {
        Ok(result) => {
            let stdout = String::from_utf8_lossy(&result.stdout);
            let stderr = String::from_utf8_lossy(&result.stderr);

            if result.status.success() {
                info!(
                    "Successfully compiled auction_n for {} parties",
                    num_parties
                );
                if !stdout.is_empty() {
                    info!("Compile output: {}", stdout);
                }
                Ok(())
            } else {
                error!("Compilation failed!");
                if !stderr.is_empty() {
                    error!("Compile errors: {}", stderr);
                }
                Err(MarketError::Process(format!(
                    "Failed to compile MPC program for {num_parties} parties"
                )))
            }
        }
        Err(e) => Err(MarketError::Process(format!(
            "Failed to run compile.py: {e}"
        ))),
    }
}

/// Spawn the resolved MP-SPDZ protocol binary, write the bid value to its stdin, and collect output.
#[allow(clippy::too_many_lines)]
pub(crate) async fn spawn_mpc_party(
    mp_spdz_dir: &str,
    party_id: usize,
    num_parties: usize,
    hosts_file: &std::path::Path,
    bid_value: u64,
    base_port: u16,
    timeout_secs: u64,
) -> MarketResult<std::process::Output> {
    // Defence in depth: auction_n.mpc compares at 16 bits, so an out-of-range
    // input would yield a silently wrong winner. Refuse before spawning.
    crate::marketplace::validate_bid_amount("MPC input", bid_value)?;

    let protocol_binary = resolve_protocol(num_parties);

    info!(
        "Executing MP-SPDZ {} program ({}, interactive)...",
        compiled_program_name(&protocol_binary, num_parties),
        protocol_binary
    );

    let program_name = compiled_program_name(&protocol_binary, num_parties);
    let mut cmd = Command::new(format!("{mp_spdz_dir}/{protocol_binary}"));
    // MP-SPDZ binaries link against libraries in <MP-SPDZ>/local/lib (e.g. a
    // pinned boost) that may no longer exist system-wide; prepend it so the
    // spawn does not depend on the caller's environment.
    let local_lib = format!("{mp_spdz_dir}/local/lib");
    let ld_library_path = match std::env::var("LD_LIBRARY_PATH") {
        Ok(existing) if !existing.is_empty() => format!("{local_lib}:{existing}"),
        _ => local_lib,
    };
    cmd.env("LD_LIBRARY_PATH", ld_library_path)
        .current_dir(mp_spdz_dir)
        .arg("-p")
        .arg(party_id.to_string());
    // replicated-ring-party.x is fixed at 3 parties (no -N flag).
    // All other protocols (mascot, semi, shamir) accept -N.
    if !protocol_binary.contains("replicated-ring") {
        cmd.arg("-N").arg(num_parties.to_string());
    }
    cmd.arg("-pn")
        .arg(base_port.to_string())
        .arg("-OF")
        .arg(".") // Output to stdout
        .arg("-ip")
        .arg(hosts_file.to_str().unwrap_or("HOSTS"))
        .arg("-I") // Interactive mode: read inputs from stdin
        .arg(&program_name)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let spawn_result = cmd.spawn();

    let mut child = match spawn_result {
        Ok(child) => child,
        Err(e) => {
            return Err(MarketError::Process(format!(
                "Failed to spawn {protocol_binary}: {e}"
            )));
        }
    };

    // Write bid value to stdin, then close the pipe (EOF)
    {
        use tokio::io::AsyncWriteExt;
        let mut stdin = child.stdin.take().ok_or_else(|| {
            MarketError::Process(format!("Failed to open stdin pipe to {protocol_binary}"))
        })?;
        stdin
            .write_all(format!("{bid_value}\n").as_bytes())
            .await
            .map_err(|e| {
                MarketError::Process(format!("Failed to write bid value to stdin: {e}"))
            })?;
        // stdin is dropped here, sending EOF
    }

    // Collect stdout/stderr in background tasks so we keep &mut child for kill()
    let mut stdout_pipe = child.stdout.take().ok_or_else(|| {
        MarketError::Process(format!(
            "stdout pipe not available on {protocol_binary} process"
        ))
    })?;
    let mut stderr_pipe = child.stderr.take().ok_or_else(|| {
        MarketError::Process(format!(
            "stderr pipe not available on {protocol_binary} process"
        ))
    })?;

    let stdout_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Err(e) = tokio::io::AsyncReadExt::read_to_end(&mut stdout_pipe, &mut buf).await {
            tracing::warn!("Failed to read MPC process stdout: {}", e);
        }
        buf
    });
    let stderr_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Err(e) = tokio::io::AsyncReadExt::read_to_end(&mut stderr_pipe, &mut buf).await {
            tracing::warn!("Failed to read MPC process stderr: {}", e);
        }
        buf
    });

    match tokio::time::timeout(std::time::Duration::from_secs(timeout_secs), child.wait()).await {
        Ok(Ok(status)) => {
            let stdout = stdout_task.await.unwrap_or_default();
            let stderr = stderr_task.await.unwrap_or_default();
            check_mpc_exit(
                &protocol_binary,
                std::process::Output {
                    status,
                    stdout,
                    stderr,
                },
            )
        }
        Ok(Err(e)) => Err(MarketError::Process(format!(
            "Failed to execute {protocol_binary}: {e}"
        ))),
        Err(_) => {
            let _ = child.kill().await;
            // Reap the zombie process to prevent resource leak
            match tokio::time::timeout(
                std::time::Duration::from_secs(crate::config::MPC_ZOMBIE_REAP_TIMEOUT_SECS),
                child.wait(),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => tracing::error!("Failed to reap MPC process: {}", e),
                Err(_) => tracing::error!("Timeout waiting for MPC process to exit after kill"),
            }
            // Log any output captured before kill for diagnostics
            let stderr = stderr_task.await.unwrap_or_default();
            if !stderr.is_empty() {
                let stderr_str = String::from_utf8_lossy(&stderr);
                error!("MP-SPDZ stderr on timeout:\n{}", stderr_str);
            }
            Err(MarketError::Timeout(format!(
                "MPC execution timed out after {timeout_secs} seconds"
            )))
        }
    }
}

/// Treat a non-zero MP-SPDZ exit as an MPC failure (with the stderr tail),
/// so callers never report a crashed/aborted run as a completed MPC.
fn check_mpc_exit(
    protocol_binary: &str,
    output: std::process::Output,
) -> MarketResult<std::process::Output> {
    if output.status.success() {
        return Ok(output);
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let lines: Vec<&str> = stderr.lines().collect();
    let tail = lines[lines.len().saturating_sub(10)..].join("\n");
    error!("{protocol_binary} exited with {}:\n{tail}", output.status);
    Err(MarketError::Mpc(format!(
        "{protocol_binary} exited with {}: {}",
        output.status,
        lines.last().copied().unwrap_or("")
    )))
}

/// Build the `BENCH: mpc_complete` JSON payload. Metrics MP-SPDZ did not
/// report are emitted as JSON `null` (an empty CSV cell downstream), never as
/// numeric sentinels that would pollute aggregates.
#[allow(clippy::too_many_arguments)]
pub(crate) fn mpc_complete_bench_json(
    party_id: usize,
    mpc_wall_secs: f64,
    perf: &MpcPerfMetrics,
    tunnel_bytes: (u64, u64),
    app_calls: (u64, u64),
) -> String {
    let f = |v: Option<f64>, decimals: usize| {
        v.map_or_else(|| "null".to_string(), |x| format!("{x:.decimals$}"))
    };
    let rounds = perf
        .rounds
        .map_or_else(|| "null".to_string(), |r| r.to_string());
    format!(
        "{{\"event\":\"mpc_complete\",\"party_id\":{party_id},\"mpc_wall_secs\":{mpc_wall_secs:.2},\
         \"mpc_self_secs\":{},\"data_sent_mb\":{},\"rounds\":{rounds},\"global_data_mb\":{},\
         \"tunnel_bytes_sent\":{},\"tunnel_bytes_recv\":{},\
         \"app_calls_sent\":{},\"app_calls_recv\":{}}}",
        f(perf.time_secs, 2),
        f(perf.data_sent_mb, 3),
        f(perf.global_data_mb, 3),
        tunnel_bytes.0,
        tunnel_bytes.1,
        app_calls.0,
        app_calls.1,
    )
}

/// Parse seller (party 0) MPC output to extract the winner party ID and winning bid.
///
/// Looks for lines like `"Winning bid: 42"` and `"Winner: Party 2"`.
/// Returns `Some((winner_party_id, winning_bid))` or `None` if parsing fails.
pub(crate) fn parse_seller_mpc_output(stdout: &str) -> Option<(usize, u64)> {
    let mut winning_bid: Option<u64> = None;
    let mut winner_party_id: Option<usize> = None;

    for line in stdout.lines() {
        if line.contains("Winning bid:") {
            if let Some(bid_str) = line.split(':').next_back() {
                winning_bid = bid_str.trim().parse().ok();
                if winning_bid.is_some() {
                    info!("Parsed winning bid from MPC output");
                }
            }
        }
        if line.contains("Winner: Party") {
            #[allow(clippy::double_ended_iterator_last)]
            if let Some(party_str) = line.split("Party").last() {
                winner_party_id = party_str.trim().parse().ok();
                if let Some(pid) = winner_party_id {
                    info!("Parsed winner party ID from MPC output: {}", pid);
                }
            }
        }
    }

    match (winning_bid, winner_party_id) {
        (Some(bid), Some(pid)) => Some((pid, bid)),
        _ => None,
    }
}

/// Parse bidder (party 1..N) MPC output.
///
/// Returns `Some(true|false)` when the result marker is present, otherwise `None`.
pub(crate) fn parse_bidder_mpc_output(stdout: &str) -> Option<bool> {
    for line in stdout.lines() {
        if line.contains("You won:") {
            if line.contains("You won: 1") {
                info!("Result: I won the auction!");
                return Some(true);
            }
            info!("Result: I did not win");
            return Some(false);
        }
    }
    None
}

/// Performance metrics extracted from MP-SPDZ stderr output.
#[derive(Debug, Clone, Default)]
pub(crate) struct MpcPerfMetrics {
    /// Self-reported computation time (seconds).
    pub time_secs: Option<f64>,
    /// Data sent by this party (MB).
    pub data_sent_mb: Option<f64>,
    /// Number of communication rounds.
    pub rounds: Option<u64>,
    /// Global data sent across all parties (MB).
    pub global_data_mb: Option<f64>,
}

/// Parse MP-SPDZ performance metrics from process stderr.
///
/// Looks for the standard BaseMachine.cpp output lines:
///   `Time = 8.312 seconds`
///   `Data sent = 1.23 MB in ~456 rounds (party 0 only)`
///   `Global data sent = 3.45 MB (all parties)`
pub(crate) fn parse_mpc_stderr_metrics(stderr: &str) -> MpcPerfMetrics {
    let mut m = MpcPerfMetrics::default();
    for line in stderr.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("Time = ") {
            if let Some(secs_str) = rest.strip_suffix("seconds") {
                m.time_secs = secs_str.trim().parse().ok();
            }
        }
        if line.starts_with("Data sent = ") {
            // "Data sent = 1.23 MB in ~456 rounds ..."
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() >= 7 {
                m.data_sent_mb = parts[3].parse().ok();
                m.rounds = parts[6].trim_start_matches('~').parse().ok();
            }
        }
        if line.starts_with("Global data sent = ") {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() >= 5 {
                m.global_data_mb = parts[4].parse().ok();
            }
        }
    }
    m
}

/// Parse the MPC attestation value from stdout
pub(crate) fn parse_attestation(stdout: &str) -> Option<String> {
    for line in stdout.lines() {
        if line.contains("MPC_ATTESTATION:") {
            if let Some(val_str) = line.split(':').next_back() {
                let trimmed = val_str.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
    }
    None
}

/// Structured machine-readable MPC result contract parsed from process output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MpcResultContract {
    pub role: String,
    pub winner_party_id: Option<usize>,
    pub winning_bid: Option<u64>,
    pub i_won: Option<bool>,
    pub result_attestation: Option<String>,
}

impl MpcResultContract {
    pub(crate) fn from_seller_stdout(stdout: &str) -> MarketResult<Self> {
        let (winner_party_id, winning_bid) = parse_seller_mpc_output(stdout).ok_or_else(|| {
            MarketError::Process(
                "Seller MPC result contract parse failed: missing winner or bid fields".into(),
            )
        })?;
        let result_attestation = parse_attestation(stdout);

        Ok(Self {
            role: "seller".to_string(),
            winner_party_id: Some(winner_party_id),
            winning_bid: Some(winning_bid),
            i_won: None,
            result_attestation,
        })
    }

    pub(crate) fn from_bidder_stdout(stdout: &str) -> MarketResult<Self> {
        let i_won = parse_bidder_mpc_output(stdout).ok_or_else(|| {
            MarketError::Process(
                "Bidder MPC result contract parse failed: missing 'You won:' marker".into(),
            )
        })?;
        let result_attestation = parse_attestation(stdout);

        Ok(Self {
            role: "bidder".to_string(),
            winner_party_id: None,
            winning_bid: None,
            i_won: Some(i_won),
            result_attestation,
        })
    }
}

// ---------------------------------------------------------------------------
// RAII cleanup guard for tunnel proxy + hosts file
// ---------------------------------------------------------------------------

/// Ensures MPC tunnel proxy cleanup and hosts file removal on all exit paths.
///
/// The guard calls `tunnel_proxy.cleanup()` and removes the temporary hosts file
/// when it is dropped, eliminating duplicated cleanup code in success/error branches.
pub(crate) struct MpcCleanupGuard {
    tunnel_proxy: Option<MpcTunnelProxy>,
    hosts_file: std::path::PathBuf,
}

impl MpcCleanupGuard {
    pub(crate) const fn new(tunnel_proxy: MpcTunnelProxy, hosts_file: std::path::PathBuf) -> Self {
        Self {
            tunnel_proxy: Some(tunnel_proxy),
            hosts_file,
        }
    }
}

impl Drop for MpcCleanupGuard {
    fn drop(&mut self) {
        if let Some(proxy) = self.tunnel_proxy.take() {
            proxy.cleanup();
        }
        let _ = std::fs::remove_file(&self.hosts_file);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn output_with_status(raw: i32, stderr: &str) -> std::process::Output {
        use std::os::unix::process::ExitStatusExt;
        std::process::Output {
            status: std::process::ExitStatus::from_raw(raw),
            stdout: Vec::new(),
            stderr: stderr.as_bytes().to_vec(),
        }
    }

    #[test]
    fn test_check_mpc_exit_nonzero_is_mpc_error() {
        // raw wait status 256 == exit code 1
        let result = check_mpc_exit("mascot-party.x", output_with_status(256, "boom\nfatal"));
        match result {
            Err(MarketError::Mpc(msg)) => assert!(msg.contains("fatal"), "{msg}"),
            other => panic!("expected Mpc error, got {other:?}"),
        }
        // Killed by signal (SIGKILL) is also a failure.
        assert!(check_mpc_exit("mascot-party.x", output_with_status(9, "")).is_err());
    }

    #[test]
    fn test_check_mpc_exit_zero_is_ok() {
        assert!(check_mpc_exit("mascot-party.x", output_with_status(0, "")).is_ok());
    }

    #[test]
    fn test_mpc_complete_bench_json_missing_metrics_are_null() {
        let json = mpc_complete_bench_json(0, 1.5, &MpcPerfMetrics::default(), (10, 20), (3, 4));
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["event"], "mpc_complete");
        assert!(v["mpc_self_secs"].is_null());
        assert!(v["data_sent_mb"].is_null());
        assert!(v["rounds"].is_null());
        assert!(v["global_data_mb"].is_null());
        assert_eq!(v["mpc_wall_secs"].as_f64(), Some(1.5));
        assert_eq!(v["tunnel_bytes_recv"].as_u64(), Some(20));
        assert_eq!(v["app_calls_recv"].as_u64(), Some(4));
    }

    #[test]
    fn test_mpc_complete_bench_json_present_metrics() {
        let perf = MpcPerfMetrics {
            time_secs: Some(8.312),
            data_sent_mb: Some(1.23),
            rounds: Some(456),
            global_data_mb: Some(3.45),
        };
        let v: serde_json::Value =
            serde_json::from_str(&mpc_complete_bench_json(2, 9.0, &perf, (0, 0), (0, 0))).unwrap();
        assert_eq!(v["mpc_self_secs"].as_f64(), Some(8.31));
        assert_eq!(v["rounds"].as_u64(), Some(456));
        assert_eq!(v["global_data_mb"].as_f64(), Some(3.45));
    }

    #[test]
    fn test_compiled_program_name_keyed_by_compile_flags() {
        assert_eq!(
            compiled_program_name("mascot-party.x", 3),
            "field-auction_n-3"
        );
        assert_eq!(
            compiled_program_name("shamir-party.x", 5),
            "field-auction_n-5"
        );
        assert_eq!(
            compiled_program_name("replicated-ring-party.x", 3),
            "ring64-auction_n-3"
        );
        assert_ne!(
            compiled_program_name("mascot-party.x", 3),
            compiled_program_name("replicated-ring-party.x", 3)
        );
        assert_eq!(
            compile_args("replicated-ring-party.x", 3),
            ["-R", "64", "-o", "ring64", "auction_n", "--", "3"]
        );
        assert_eq!(
            compile_args("mascot-party.x", 4),
            ["-o", "field", "auction_n", "--", "4"]
        );
    }

    #[tokio::test]
    async fn test_spawn_mpc_party_rejects_out_of_range_bid() {
        for bad in [0, crate::config::MAX_BID + 1] {
            // Directory does not exist: validation must fail before any spawn.
            let result = spawn_mpc_party(
                "/nonexistent-mp-spdz",
                1,
                3,
                std::path::Path::new("HOSTS"),
                bad,
                0,
                1,
            )
            .await;
            assert!(
                matches!(result, Err(MarketError::Validation(_))),
                "bid {bad} must be rejected before spawning MP-SPDZ"
            );
        }
    }

    #[test]
    fn test_parse_seller_output_valid() {
        let output = r"
MP-SPDZ starting...
Loading program...
MPC_ATTESTATION: 36893488147419103274
Winning bid: 42
Winner: Party 2
MPC execution completed
";
        let result = parse_seller_mpc_output(output);
        assert_eq!(result, Some((2, 42)));
    }

    #[test]
    fn test_parse_seller_output_no_winner() {
        let output = r"
MP-SPDZ starting...
Winning bid: 100
MPC execution completed
";
        let result = parse_seller_mpc_output(output);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_seller_output_no_bid() {
        let output = r"
MP-SPDZ starting...
Winner: Party 1
MPC execution completed
";
        let result = parse_seller_mpc_output(output);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_seller_output_empty() {
        let output = "";
        let result = parse_seller_mpc_output(output);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_seller_output_party_zero() {
        let output = r"
MP-SPDZ starting...
MPC_ATTESTATION: 999
Winning bid: 999
Winner: Party 0
MPC execution completed
";
        let result = parse_seller_mpc_output(output);
        assert_eq!(result, Some((0, 999)));
    }

    #[test]
    fn test_parse_bidder_output_won() {
        let output = r"
MP-SPDZ starting...
Loading program...
MPC_ATTESTATION: 123456789
You won: 1
MPC execution completed
";
        let result = parse_bidder_mpc_output(output);
        assert_eq!(result, Some(true));
    }

    #[test]
    fn test_parse_bidder_output_lost() {
        let output = r"
MP-SPDZ starting...
Loading program...
MPC_ATTESTATION: 123456789
You won: 0
MPC execution completed
";
        let result = parse_bidder_mpc_output(output);
        assert_eq!(result, Some(false));
    }

    #[test]
    fn test_parse_bidder_output_empty() {
        let output = "";
        let result = parse_bidder_mpc_output(output);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_bidder_output_no_result_line() {
        let output = r"
MP-SPDZ starting...
Loading program...
MPC execution completed
";
        let result = parse_bidder_mpc_output(output);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_attestation() {
        let output = "MPC_ATTESTATION: 123456789\n";
        let result = parse_attestation(output);
        assert_eq!(result, Some("123456789".to_string()));
    }

    #[test]
    fn test_parse_attestation_empty() {
        let output = "";
        let result = parse_attestation(output);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_attestation_not_found() {
        let output = "Some other output\nNo attestation here\n";
        let result = parse_attestation(output);
        assert_eq!(result, None);
    }

    #[test]
    fn test_contract_from_seller_stdout() {
        let output = "MPC_ATTESTATION: 55340232221128778\nWinning bid: 77\nWinner: Party 3\n";
        let contract = MpcResultContract::from_seller_stdout(output).unwrap();
        assert_eq!(contract.role, "seller");
        assert_eq!(contract.winner_party_id, Some(3));
        assert_eq!(contract.winning_bid, Some(77));
        assert_eq!(contract.i_won, None);
        assert_eq!(
            contract.result_attestation,
            Some("55340232221128778".to_string())
        );
    }

    #[test]
    fn test_contract_from_bidder_stdout() {
        let output = "MPC_ATTESTATION: 55340232221128778\nYou won: 1\n";
        let contract = MpcResultContract::from_bidder_stdout(output).unwrap();
        assert_eq!(contract.role, "bidder");
        assert_eq!(contract.i_won, Some(true));
        assert_eq!(contract.winner_party_id, None);
        assert_eq!(contract.winning_bid, None);
        assert_eq!(
            contract.result_attestation,
            Some("55340232221128778".to_string())
        );
    }
}
