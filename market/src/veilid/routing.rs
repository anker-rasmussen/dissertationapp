//! Shared Veilid routing contexts and retry backoff.
//!
//! Every private-route `app_call` in the market goes through one of the
//! [`RoutingContexts`] built once per node, so hop count, stability and
//! sequencing are tuned in a single place instead of per call site.
//!
//! No `dht` context is provided here: DHT operations live in
//! [`super::dht::DHTOperations`], which builds its own context.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rand::Rng;
use veilid_core::{
    RoutingContext, SafetySelection, SafetySpec, Sequencing, Stability, VeilidAPI, VeilidAPIResult,
};

use crate::config::mpc_route_hop_count;

/// Sequencing preference for control traffic (route announcements, ready
/// barrier, auction broadcasts, winner reveal).
///
/// `PreferOrdered` favours ordered transports but falls back to unordered
/// ones, so control messages are still deliverable when no ordered path
/// exists.
pub const CONTROL_SEQUENCING: Sequencing = Sequencing::PreferOrdered;

/// Sequencing preference for the MPC tunnel data path.
///
/// `PreferOrdered` rather than `EnsureOrdered`: `EnsureOrdered` makes
/// Veilid refuse to build or use a route when no ordered path is available,
/// which would turn a degraded network into hard `InvalidTarget`/`TryAgain`
/// failures.  The tunnel already restores order itself with a per-stream
/// reorder buffer, so a soft preference is sufficient.
pub const MPC_SEQUENCING: Sequencing = Sequencing::PreferOrdered;

/// Routing contexts shared by all components of one node.
///
/// Cheap to clone (reference-counted).  Each context is created lazily on
/// first use and cached, so construction is infallible even though Veilid's
/// `routing_context()`/`with_safety()` can fail once the API is shut down.
#[derive(Clone)]
pub struct RoutingContexts {
    inner: Arc<Inner>,
}

struct Inner {
    api: VeilidAPI,
    control: OnceLock<RoutingContext>,
    mpc: OnceLock<RoutingContext>,
}

impl RoutingContexts {
    /// Create the (initially empty) context set for `api`.
    pub fn new(api: VeilidAPI) -> Self {
        Self {
            inner: Arc::new(Inner {
                api,
                control: OnceLock::new(),
                mpc: OnceLock::new(),
            }),
        }
    }

    /// Context for private-route control traffic (see [`CONTROL_SEQUENCING`]).
    pub fn control(&self) -> VeilidAPIResult<RoutingContext> {
        self.get_or_build(&self.inner.control, CONTROL_SEQUENCING)
    }

    /// Context for the MPC tunnel data path (see [`MPC_SEQUENCING`]).
    pub fn mpc(&self) -> VeilidAPIResult<RoutingContext> {
        self.get_or_build(&self.inner.mpc, MPC_SEQUENCING)
    }

    fn get_or_build(
        &self,
        slot: &OnceLock<RoutingContext>,
        sequencing: Sequencing,
    ) -> VeilidAPIResult<RoutingContext> {
        if let Some(ctx) = slot.get() {
            return Ok(ctx.clone());
        }
        let ctx = self
            .inner
            .api
            .routing_context()?
            .with_safety(SafetySelection::Safe(SafetySpec {
                preferred_route: None,
                hop_count: mpc_route_hop_count(),
                stability: Stability::LowLatency,
                sequencing,
            }))?;
        // A concurrent builder may have won the race; either context is equivalent.
        Ok(slot.get_or_init(|| ctx).clone())
    }
}

/// Bounded exponential backoff with equal jitter.
///
/// The nominal delay starts at `base` and doubles on every call up to `cap`;
/// the returned delay is uniformly drawn from `[nominal/2, nominal]` so that
/// concurrent senders retrying the same peer do not synchronise.
#[derive(Debug, Clone)]
pub struct Backoff {
    next: Duration,
    cap: Duration,
}

impl Backoff {
    /// Default first delay for send retries.
    pub const DEFAULT_BASE: Duration = Duration::from_millis(50);
    /// Default maximum nominal delay for send retries.
    pub const DEFAULT_CAP: Duration = Duration::from_secs(1);

    /// Backoff starting at `base` and saturating at `cap`.
    pub const fn new(base: Duration, cap: Duration) -> Self {
        Self { next: base, cap }
    }

    /// The default send-retry schedule (50 ms doubling to 1 s).
    pub const fn for_sends() -> Self {
        Self::new(Self::DEFAULT_BASE, Self::DEFAULT_CAP)
    }

    /// Return the next jittered delay and advance the schedule.
    pub fn next_delay(&mut self) -> Duration {
        let nominal = self.next.min(self.cap);
        self.next = nominal.saturating_mul(2).min(self.cap);
        let half = nominal / 2;
        half + rand::thread_rng().gen_range(Duration::ZERO..=half)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_stay_within_equal_jitter_bounds_and_double() {
        let mut b = Backoff::new(Duration::from_millis(50), Duration::from_secs(1));
        let nominals = [50u64, 100, 200, 400, 800, 1000, 1000, 1000];
        for nominal in nominals {
            let d = b.next_delay();
            assert!(
                d >= Duration::from_millis(nominal / 2),
                "{d:?} < half of {nominal}"
            );
            assert!(d <= Duration::from_millis(nominal), "{d:?} > {nominal}");
        }
    }

    #[test]
    fn zero_base_yields_zero_delay() {
        let mut b = Backoff::new(Duration::ZERO, Duration::from_secs(1));
        assert_eq!(b.next_delay(), Duration::ZERO);
    }

    #[test]
    fn cap_below_base_is_respected() {
        let mut b = Backoff::new(Duration::from_secs(5), Duration::from_millis(100));
        assert!(b.next_delay() <= Duration::from_millis(100));
    }

    #[tokio::test]
    async fn contexts_are_built_once_and_shared() {
        let veilid = crate::mocks::OfflineVeilid::start().await;
        let rc = RoutingContexts::new(veilid.api);
        let clone = rc.clone();
        assert!(rc.control().is_ok());
        assert!(clone.mpc().is_ok());
        assert!(rc.inner.control.get().is_some());
        assert!(clone.inner.control.get().is_some());
    }
}
