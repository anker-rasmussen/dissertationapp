//! Wake-ups for coordinator waits: a DHT watch, an in-process signal or a
//! safety-net timer, whichever fires first.
//!
//! Veilid 0.5.8 watches can lag on small networks and never report a node's
//! own writes, so a watch only makes the common case prompt: callers re-read
//! on every wake, timer included, and pick the timer as the slowest cadence
//! at which they can still afford to miss a notification.

use std::time::Duration;

use tokio::sync::watch;
use tracing::debug;
use veilid_core::{RecordKey, ValueSubkeyRangeSet};

use crate::traits::DhtStore;
use crate::veilid::dht::DhtWatch;

/// Why [`ChangeWaker::wait`] returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Wake {
    /// Something watched changed, or must be re-read (watch re-armed,
    /// subscriber lagged).
    Changed,
    /// The timeout elapsed first.
    Timeout,
}

/// Waits until a watched DHT record or a local signal changes, or a timeout.
#[derive(Debug, Default)]
pub(super) struct ChangeWaker {
    dht: Option<DhtWatch>,
    signal: Option<watch::Receiver<()>>,
}

impl ChangeWaker {
    /// Wake on changes other nodes make to `subkeys` of `key`.
    ///
    /// If the watch cannot be installed the waker falls back to its timer
    /// ([`Self::is_watching`] reports which).
    pub(super) async fn watching<D: DhtStore>(
        dht: &D,
        key: &RecordKey,
        subkeys: ValueSubkeyRangeSet,
    ) -> Self {
        let dht = match dht.watch_subkeys(key, subkeys).await {
            Ok(watch) => Some(watch),
            Err(e) => {
                debug!(key = %key, "DHT watch unavailable, falling back to polling: {e}");
                None
            }
        };
        Self { dht, signal: None }
    }

    /// Also wake whenever `signal` is sent to (changes seen only since this
    /// call count).
    #[must_use]
    pub(super) fn with_signal(mut self, mut signal: watch::Receiver<()>) -> Self {
        signal.mark_unchanged();
        self.signal = Some(signal);
        self
    }

    /// Whether a DHT watch is installed (and its hub still alive).
    pub(super) const fn is_watching(&self) -> bool {
        self.dht.is_some()
    }

    /// Wait for the next change, at most `timeout`.
    pub(super) async fn wait(&mut self, timeout: Duration) -> Wake {
        tokio::select! {
            () = next_dht_change(&mut self.dht) => Wake::Changed,
            () = next_signal(&mut self.signal) => Wake::Changed,
            () = tokio::time::sleep(timeout) => Wake::Timeout,
        }
    }
}

/// Resolves on the next change; never, once the watch is gone.
async fn next_dht_change(watch: &mut Option<DhtWatch>) {
    if let Some(subscription) = watch.as_mut() {
        if subscription.recv().await.is_some() {
            return;
        }
        // The node's watch hub is gone: only the timer is left.
        *watch = None;
    }
    std::future::pending::<()>().await;
}

/// Resolves on the next signal; never, once every sender is gone.
async fn next_signal(signal: &mut Option<watch::Receiver<()>>) {
    if let Some(rx) = signal.as_mut() {
        if rx.changed().await.is_ok() {
            return;
        }
        *signal = None;
    }
    std::future::pending::<()>().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::dht::SharedDhtHandle;
    use crate::mocks::{make_test_public_key, MockDht};

    const LONG: Duration = Duration::from_secs(30);
    const SHORT: Duration = Duration::from_millis(20);

    async fn two_nodes() -> (MockDht, MockDht, <MockDht as DhtStore>::OwnedRecord) {
        let shared = SharedDhtHandle::new();
        let writer = shared.create_party_view(make_test_public_key(1));
        let reader = shared.create_party_view(make_test_public_key(2));
        let record = writer.create_record().await.unwrap();
        (writer, reader, record)
    }

    #[tokio::test]
    async fn wakes_on_another_nodes_write() {
        let (writer, reader, record) = two_nodes().await;
        let mut waker =
            ChangeWaker::watching(&reader, &record.key, ValueSubkeyRangeSet::single(1)).await;
        assert!(waker.is_watching());

        let wait = tokio::spawn(async move { waker.wait(LONG).await });
        tokio::time::sleep(SHORT).await;
        writer
            .set_subkey(&record, 1, b"bid".to_vec())
            .await
            .unwrap();
        let woke = tokio::time::timeout(Duration::from_secs(5), wait).await;
        assert_eq!(woke.unwrap().unwrap(), Wake::Changed);
    }

    #[tokio::test]
    async fn own_writes_and_other_subkeys_only_time_out() {
        let (writer, reader, record) = two_nodes().await;
        let mut own =
            ChangeWaker::watching(&writer, &record.key, ValueSubkeyRangeSet::full()).await;
        let mut other =
            ChangeWaker::watching(&reader, &record.key, ValueSubkeyRangeSet::single(1)).await;
        writer
            .set_subkey(&record, 1, b"mine".to_vec())
            .await
            .unwrap();
        writer.set_subkey(&record, 0, b"x".to_vec()).await.unwrap();
        assert_eq!(own.wait(SHORT).await, Wake::Timeout);
        // The subkey-1 write was queued for the reader; the subkey-0 one not.
        assert_eq!(other.wait(SHORT).await, Wake::Changed);
        assert_eq!(other.wait(SHORT).await, Wake::Timeout);
    }

    #[tokio::test]
    async fn re_armed_watch_asks_for_a_reread() {
        let (_writer, reader, record) = two_nodes().await;
        let mut waker =
            ChangeWaker::watching(&reader, &record.key, ValueSubkeyRangeSet::single(1)).await;
        assert_eq!(reader.expire_watch(&record.key), 1);
        assert_eq!(waker.wait(LONG).await, Wake::Changed);
    }

    #[tokio::test]
    async fn failed_watch_falls_back_to_the_timer() {
        let dht = MockDht::new();
        let missing = crate::mocks::make_test_record_key(99);
        let mut waker = ChangeWaker::watching(&dht, &missing, ValueSubkeyRangeSet::full()).await;
        assert!(!waker.is_watching());
        assert_eq!(waker.wait(SHORT).await, Wake::Timeout);
    }

    #[tokio::test]
    async fn local_signal_wakes_only_for_later_sends() {
        let (tx, rx) = watch::channel(());
        tx.send_replace(());
        // Sent before subscribing: not a change for this waker.
        let mut waker = ChangeWaker::default().with_signal(rx);
        assert_eq!(waker.wait(SHORT).await, Wake::Timeout);
        tx.send_replace(());
        assert_eq!(waker.wait(LONG).await, Wake::Changed);
        drop(tx);
        // All senders gone: the timer still works.
        assert_eq!(waker.wait(SHORT).await, Wake::Timeout);
    }
}
