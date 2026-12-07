//! Low-overhead per-peer telemetry for the MPC tunnel.
//!
//! Everything here is lock-free (relaxed atomics on a fixed set of peers
//! known at construction) so the per-chunk hot path does no allocation and
//! takes no lock.  The aggregate is emitted as one summary event per peer
//! when the tunnel is cleaned up; per-chunk detail goes out as DEBUG/TRACE
//! events on [`TARGET`] so a single run can attribute a stall to a slow
//! `app_call`, a retry, a reorder gap, or a slow local write.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// Tracing target for every tunnel telemetry event.
pub(super) const TARGET: &str = "market::mpc::tunnel";

/// A single `app_call`, reorder gap, or delivery slower than this is
/// reported at WARN (and makes the peer summary a WARN).
pub(super) const SLOW_THRESHOLD: Duration = Duration::from_secs(1);

/// Saturating conversion to whole microseconds.
pub(super) fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

/// Short, stable label for an `app_call` error, for the `error_kind` field.
pub(super) const fn api_error_kind(e: &veilid_core::VeilidAPIError) -> &'static str {
    use veilid_core::VeilidAPIError as E;
    match e {
        E::Timeout => "timeout",
        E::TryAgain { .. } => "try_again",
        E::InvalidTarget { .. } => "invalid_target",
        E::NoConnection { .. } => "no_connection",
        E::Shutdown => "shutdown",
        E::NotInitialized => "not_initialized",
        E::Internal { .. } => "internal",
        _ => "other",
    }
}

/// Saturating conversion to whole milliseconds.
fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Sub-buckets per power of two: 2 bits = 4 sub-buckets = ~25% resolution.
const SUB_BITS: u32 = 2;
const SUB: u64 = 1 << SUB_BITS;
/// Powers of two covered (2^40 µs ≈ 12.7 days); larger values clamp.
const OCTAVES: usize = 40;
const BUCKETS: usize = OCTAVES << SUB_BITS;

/// Fixed-size log-linear latency histogram over microseconds.
///
/// Values below `SUB` µs get exact buckets; above that each power of two is
/// split into `SUB` linear sub-buckets.  Quantiles report the bucket's upper
/// bound, clamped to the exact recorded maximum.
pub(super) struct LatencyHistogram {
    buckets: [AtomicU64; BUCKETS],
    max_us: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            max_us: AtomicU64::new(0),
        }
    }
}

impl LatencyHistogram {
    #[allow(clippy::cast_possible_truncation)] // bounded by BUCKETS
    const fn bucket_index(us: u64) -> usize {
        if us < SUB {
            return us as usize;
        }
        let msb = u64::BITS - 1 - us.leading_zeros();
        let sub = (us >> (msb - SUB_BITS)) & (SUB - 1);
        let idx = (msb - SUB_BITS + 1) as usize * SUB as usize + sub as usize;
        if idx < BUCKETS {
            idx
        } else {
            BUCKETS - 1
        }
    }

    /// Largest value (µs) that maps to bucket `idx`.
    const fn bucket_upper(idx: usize) -> u64 {
        let idx = idx as u64;
        if idx < SUB {
            return idx;
        }
        let shift = idx / SUB - 1;
        let lower = (SUB + idx % SUB) << shift;
        lower + (1 << shift) - 1
    }

    pub(super) fn record(&self, d: Duration) {
        let us = micros(d);
        self.buckets[Self::bucket_index(us)].fetch_add(1, Relaxed);
        self.max_us.fetch_max(us, Relaxed);
    }

    pub(super) fn count(&self) -> u64 {
        self.buckets.iter().map(|b| b.load(Relaxed)).sum()
    }

    pub(super) fn max(&self) -> Duration {
        Duration::from_micros(self.max_us.load(Relaxed))
    }

    /// Quantile in per-mille (500 = p50, 950 = p95).  Zero when empty.
    pub(super) fn quantile(&self, per_mille: u64) -> Duration {
        let total = self.count();
        if total == 0 {
            return Duration::ZERO;
        }
        let rank = (total * per_mille.min(1000)).div_ceil(1000).max(1);
        let mut seen = 0;
        for (idx, bucket) in self.buckets.iter().enumerate() {
            seen += bucket.load(Relaxed);
            if seen >= rank {
                let upper = Self::bucket_upper(idx).min(self.max_us.load(Relaxed));
                return Duration::from_micros(upper);
            }
        }
        self.max()
    }
}

/// Lock-free counters for one peer, in both directions.
#[derive(Default)]
pub(super) struct PeerStats {
    // --- send (local MP-SPDZ → Veilid → peer) ---
    chunks_sent: AtomicU64,
    bytes_sent: AtomicU64,
    /// Failed `app_call` attempts (error or NACK) on data chunks.
    retries: AtomicU64,
    /// Data chunks abandoned after exhausting retries.
    failed_chunks: AtomicU64,
    /// `app_call` attempts (any outcome) slower than [`SLOW_THRESHOLD`].
    slow_calls: AtomicU64,
    /// RTT of the acknowledged attempt per data chunk.
    rtt: LatencyHistogram,
    /// Time from reading a chunk off local TCP to its ACK (pipeline wait,
    /// retries and backoff included).
    send_total: LatencyHistogram,
    /// Last enqueue time as µs since the tunnel epoch, +1 (0 = none yet).
    last_enqueue_us: AtomicU64,
    max_send_idle_us: AtomicU64,
    // --- receive (peer → Veilid → local MP-SPDZ) ---
    chunks_recv: AtomicU64,
    bytes_recv: AtomicU64,
    reorder_gaps: AtomicU64,
    slow_gaps: AtomicU64,
    max_reorder_wait_us: AtomicU64,
    max_gap_depth: AtomicU64,
    /// Arrival (`process_call`) → written into the local MP-SPDZ socket.
    deliver: LatencyHistogram,
}

impl PeerStats {
    /// Note a chunk read off local TCP at `now_us` (µs since the tunnel
    /// epoch).  Returns the idle gap since the previous chunk to this peer.
    pub(super) fn record_enqueue(&self, now_us: u64) -> Option<Duration> {
        let prev = self.last_enqueue_us.swap(now_us.saturating_add(1), Relaxed);
        let prev = prev.checked_sub(1)?;
        let idle = now_us.saturating_sub(prev);
        self.max_send_idle_us.fetch_max(idle, Relaxed);
        Some(Duration::from_micros(idle))
    }

    pub(super) fn record_ack(&self, bytes: usize, rtt: Duration, total: Duration) {
        self.chunks_sent.fetch_add(1, Relaxed);
        self.bytes_sent.fetch_add(bytes as u64, Relaxed);
        self.rtt.record(rtt);
        self.send_total.record(total);
    }

    pub(super) fn record_retry(&self) {
        self.retries.fetch_add(1, Relaxed);
    }

    pub(super) fn record_failed_chunk(&self) {
        self.failed_chunks.fetch_add(1, Relaxed);
    }

    pub(super) fn record_slow_call(&self) {
        self.slow_calls.fetch_add(1, Relaxed);
    }

    pub(super) fn record_arrival(&self, bytes: usize) {
        self.chunks_recv.fetch_add(1, Relaxed);
        self.bytes_recv.fetch_add(bytes as u64, Relaxed);
    }

    pub(super) fn record_gap_depth(&self, depth: usize) {
        self.max_gap_depth.fetch_max(depth as u64, Relaxed);
    }

    pub(super) fn record_gap_closed(&self, wait: Duration) {
        self.reorder_gaps.fetch_add(1, Relaxed);
        if wait >= SLOW_THRESHOLD {
            self.slow_gaps.fetch_add(1, Relaxed);
        }
        self.max_reorder_wait_us.fetch_max(micros(wait), Relaxed);
    }

    pub(super) fn record_delivered(&self, latency: Duration) {
        self.deliver.record(latency);
    }

    pub(super) fn summary(&self) -> PeerSummary {
        PeerSummary {
            chunks_sent: self.chunks_sent.load(Relaxed),
            bytes_sent: self.bytes_sent.load(Relaxed),
            rtt_p50: self.rtt.quantile(500),
            rtt_p95: self.rtt.quantile(950),
            rtt_max: self.rtt.max(),
            send_total_p95: self.send_total.quantile(950),
            send_total_max: self.send_total.max(),
            retries: self.retries.load(Relaxed),
            failed_chunks: self.failed_chunks.load(Relaxed),
            slow_calls: self.slow_calls.load(Relaxed),
            max_send_idle: Duration::from_micros(self.max_send_idle_us.load(Relaxed)),
            chunks_recv: self.chunks_recv.load(Relaxed),
            bytes_recv: self.bytes_recv.load(Relaxed),
            reorder_gaps: self.reorder_gaps.load(Relaxed),
            slow_gaps: self.slow_gaps.load(Relaxed),
            max_reorder_wait: Duration::from_micros(self.max_reorder_wait_us.load(Relaxed)),
            max_gap_depth: self.max_gap_depth.load(Relaxed),
            deliver_p95: self.deliver.quantile(950),
            deliver_max: self.deliver.max(),
        }
    }
}

/// Point-in-time snapshot of a [`PeerStats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct PeerSummary {
    pub chunks_sent: u64,
    pub bytes_sent: u64,
    pub rtt_p50: Duration,
    pub rtt_p95: Duration,
    pub rtt_max: Duration,
    pub send_total_p95: Duration,
    pub send_total_max: Duration,
    pub retries: u64,
    pub failed_chunks: u64,
    pub slow_calls: u64,
    pub max_send_idle: Duration,
    pub chunks_recv: u64,
    pub bytes_recv: u64,
    pub reorder_gaps: u64,
    pub slow_gaps: u64,
    pub max_reorder_wait: Duration,
    pub max_gap_depth: u64,
    pub deliver_p95: Duration,
    pub deliver_max: Duration,
}

impl PeerSummary {
    /// Whether this peer saw anything that could explain a multi-second
    /// stall.  Long send-idle gaps alone do not count: MP-SPDZ is often
    /// legitimately idle while computing or waiting on another party.
    pub(super) fn is_anomalous(&self) -> bool {
        self.retries > 0
            || self.failed_chunks > 0
            || self.slow_calls > 0
            || self.slow_gaps > 0
            || self.rtt_max >= SLOW_THRESHOLD
            || self.max_reorder_wait >= SLOW_THRESHOLD
            || self.deliver_max >= SLOW_THRESHOLD
    }

    fn emit(&self, session: &str, party: usize, peer: usize) {
        macro_rules! summary_event {
            ($level:ident) => {
                $level!(
                    target: TARGET,
                    session,
                    party,
                    peer,
                    chunks_sent = self.chunks_sent,
                    bytes_sent = self.bytes_sent,
                    rtt_p50_ms = millis(self.rtt_p50),
                    rtt_p95_ms = millis(self.rtt_p95),
                    rtt_max_ms = millis(self.rtt_max),
                    send_total_p95_ms = millis(self.send_total_p95),
                    send_total_max_ms = millis(self.send_total_max),
                    retries = self.retries,
                    failed_chunks = self.failed_chunks,
                    slow_calls = self.slow_calls,
                    max_send_idle_ms = millis(self.max_send_idle),
                    chunks_recv = self.chunks_recv,
                    bytes_recv = self.bytes_recv,
                    reorder_gaps = self.reorder_gaps,
                    slow_gaps = self.slow_gaps,
                    max_reorder_wait_ms = millis(self.max_reorder_wait),
                    max_gap_depth = self.max_gap_depth,
                    deliver_p95_ms = millis(self.deliver_p95),
                    deliver_max_ms = millis(self.deliver_max),
                    "tunnel peer summary"
                )
            };
        }
        if self.is_anomalous() {
            summary_event!(warn);
        } else {
            summary_event!(info);
        }
    }
}

/// Per-peer stats for one tunnel session.  The peer set is fixed at
/// construction, so lookups need no lock.
pub(super) struct TunnelStats {
    epoch: Instant,
    peers: HashMap<usize, PeerStats>,
    summarized: AtomicBool,
}

impl TunnelStats {
    pub(super) fn new(peers: impl IntoIterator<Item = usize>) -> Self {
        Self {
            epoch: Instant::now(),
            peers: peers
                .into_iter()
                .map(|p| (p, PeerStats::default()))
                .collect(),
            summarized: AtomicBool::new(false),
        }
    }

    pub(super) fn peer(&self, party: usize) -> Option<&PeerStats> {
        self.peers.get(&party)
    }

    /// `at` as µs since this session's epoch.
    pub(super) fn offset_us(&self, at: Instant) -> u64 {
        micros(at.saturating_duration_since(self.epoch))
    }

    /// Emit one summary event per peer (INFO, or WARN if anything slow
    /// happened).  Idempotent: only the first call logs.
    pub(super) fn emit_summary(&self, session: &str, party: usize) {
        if self.summarized.swap(true, Relaxed) {
            return;
        }
        let mut peers: Vec<_> = self.peers.iter().collect();
        peers.sort_unstable_by_key(|(pid, _)| **pid);
        for (&peer, stats) in peers {
            stats.summary().emit(session, party, peer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn bucket_bounds_contain_their_values() {
        let mut prev_upper = None;
        for idx in 0..BUCKETS {
            let upper = LatencyHistogram::bucket_upper(idx);
            assert_eq!(LatencyHistogram::bucket_index(upper), idx);
            if let Some(p) = prev_upper {
                assert_eq!(
                    LatencyHistogram::bucket_index(p + 1),
                    idx,
                    "buckets contiguous"
                );
            }
            prev_upper = Some(upper);
        }
        assert_eq!(LatencyHistogram::bucket_index(u64::MAX), BUCKETS - 1);
    }

    #[test]
    fn bucket_resolution_is_within_25_percent() {
        for us in [5u64, 99, 1_000, 31_337, 2_400_000, 10_000_000] {
            let upper = LatencyHistogram::bucket_upper(LatencyHistogram::bucket_index(us));
            assert!(upper >= us && upper - us <= us / 4, "{us} -> {upper}");
        }
    }

    #[test]
    fn empty_histogram_reports_zero() {
        let h = LatencyHistogram::default();
        assert_eq!(h.count(), 0);
        assert_eq!(h.quantile(500), Duration::ZERO);
        assert_eq!(h.max(), Duration::ZERO);
    }

    #[test]
    fn quantiles_track_a_bimodal_distribution() {
        let h = LatencyHistogram::default();
        for _ in 0..90 {
            h.record(10 * MS);
        }
        for _ in 0..10 {
            h.record(5_000 * MS);
        }
        assert_eq!(h.count(), 100);
        let p50 = h.quantile(500);
        assert!(p50 >= 10 * MS && p50 <= 13 * MS, "p50 {p50:?}");
        // p90 is still the fast mode; p95 is in the stall mode.
        assert!(h.quantile(900) <= 13 * MS);
        let p95 = h.quantile(950);
        assert!(p95 >= 4_000 * MS && p95 <= 5_000 * MS, "p95 {p95:?}");
        assert_eq!(h.max(), 5_000 * MS);
        assert_eq!(h.quantile(1000), 5_000 * MS, "clamped to exact max");
    }

    #[test]
    fn idle_gap_is_time_between_consecutive_enqueues() {
        let s = PeerStats::default();
        assert_eq!(s.record_enqueue(1_000), None, "first chunk has no gap");
        assert_eq!(s.record_enqueue(1_500), Some(Duration::from_micros(500)));
        assert_eq!(s.record_enqueue(9_500), Some(Duration::from_millis(8)));
        assert_eq!(s.record_enqueue(9_600), Some(Duration::from_micros(100)));
        // Epoch-relative 0 is a valid first timestamp too.
        let t = PeerStats::default();
        assert_eq!(t.record_enqueue(0), None);
        assert_eq!(t.record_enqueue(7), Some(Duration::from_micros(7)));
        assert_eq!(s.summary().max_send_idle, Duration::from_millis(8));
    }

    #[test]
    fn summary_aggregates_send_and_receive() {
        let s = PeerStats::default();
        s.record_ack(31_000, 20 * MS, 25 * MS);
        s.record_ack(1_000, 40 * MS, 60 * MS);
        s.record_retry();
        s.record_arrival(31_000);
        s.record_arrival(500);
        s.record_gap_depth(3);
        s.record_gap_depth(1);
        s.record_gap_closed(300 * MS);
        s.record_delivered(2 * MS);

        let sum = s.summary();
        assert_eq!(sum.chunks_sent, 2);
        assert_eq!(sum.bytes_sent, 32_000);
        assert_eq!(sum.rtt_max, 40 * MS);
        assert!(sum.rtt_p50 >= 20 * MS && sum.rtt_p50 < 25 * MS);
        assert_eq!(sum.send_total_max, 60 * MS);
        assert_eq!(sum.retries, 1);
        assert_eq!(sum.chunks_recv, 2);
        assert_eq!(sum.bytes_recv, 31_500);
        assert_eq!(sum.reorder_gaps, 1);
        assert_eq!(sum.slow_gaps, 0);
        assert_eq!(sum.max_reorder_wait, 300 * MS);
        assert_eq!(sum.max_gap_depth, 3);
        assert_eq!(sum.deliver_max, 2 * MS);
    }

    #[test]
    fn anomaly_classification() {
        assert!(!PeerSummary::default().is_anomalous());
        let idle_only = PeerSummary {
            max_send_idle: 30 * SLOW_THRESHOLD,
            ..PeerSummary::default()
        };
        assert!(!idle_only.is_anomalous(), "idle gaps alone are normal");

        let s = PeerStats::default();
        s.record_gap_closed(SLOW_THRESHOLD);
        assert_eq!(s.summary().slow_gaps, 1);
        assert!(s.summary().is_anomalous());

        let r = PeerStats::default();
        r.record_retry();
        assert!(r.summary().is_anomalous());

        let d = PeerStats::default();
        d.record_delivered(SLOW_THRESHOLD);
        assert!(d.summary().is_anomalous());
    }

    #[test]
    fn tunnel_stats_peers_and_single_summary() {
        let t = TunnelStats::new([1, 2]);
        assert!(t.peer(1).is_some());
        assert!(t.peer(0).is_none());
        assert_eq!(t.offset_us(t.epoch), 0);
        assert!(t.offset_us(t.epoch + Duration::from_millis(3)) >= 3_000);
        t.emit_summary("s", 0);
        assert!(t.summarized.load(Relaxed));
        t.emit_summary("s", 0); // no-op, must not panic
    }
}
