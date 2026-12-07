//! Watch-driven discovery of peers' MPC routes.
//!
//! Each bidder publishes its MPC route blob to subkey
//! [`bid_subkeys::MPC_ROUTE`] of its bid record.  [`PeerRouteWatches`]
//! subscribes to that subkey on every peer's record and merges the change
//! notifications into one stream, so route exchange can react to a publish
//! instead of polling the DHT.

use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tracing::debug;
use veilid_core::{PublicKey, RecordKey, ValueSubkeyRangeSet};

use super::bid_announcement::MpcRouteEntry;
use crate::config::bid_subkeys;
use crate::error::MarketResult;
use crate::traits::DhtStore;

/// Notifications buffered between the per-record forwarders and the consumer.
const EVENT_CAPACITY: usize = 32;
/// Bound on one subscription (open + watch round trip); route exchange waits
/// for all of them, and an unwatched record is still covered by the poll.
const SUBSCRIBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// A peer's route subkey changed (or may have changed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerRouteChange {
    pub bidder: PublicKey,
    /// The new route blob if the notification carried it; `None` means the
    /// subkey must be re-read (no data, or a missed notification).
    pub route_blob: Option<Vec<u8>>,
}

/// Watches on the route subkey of several bid records.
///
/// Dropping this aborts the forwarding tasks, which drops their
/// [`crate::veilid::dht::DhtWatch`]es and so cancels the DHT watches.
pub struct PeerRouteWatches {
    events: mpsc::Receiver<PeerRouteChange>,
    _forwarders: JoinSet<()>,
}

impl PeerRouteWatches {
    /// Watch `targets` (bidder, bid record).  Records that cannot be watched
    /// are skipped: the caller's slow poll still covers them.
    ///
    /// Subscriptions are made concurrently: each one is a network round trip
    /// (open + watch), and route exchange waits for all of them.
    pub async fn new<D: DhtStore>(dht: &D, targets: &[(PublicKey, RecordKey)]) -> Self {
        let (tx, events) = mpsc::channel(EVENT_CAPACITY);
        let mut forwarders = JoinSet::new();
        let subscribed = futures::future::join_all(targets.iter().map(|(_, bid_key)| {
            tokio::time::timeout(
                SUBSCRIBE_TIMEOUT,
                dht.watch_subkeys(bid_key, ValueSubkeyRangeSet::single(bid_subkeys::MPC_ROUTE)),
            )
        }))
        .await;
        for ((bidder, bid_key), watch) in targets.iter().zip(subscribed) {
            let mut watch = match watch {
                Ok(Ok(watch)) => watch,
                Ok(Err(e)) => {
                    debug!(key = %bid_key, "Route watch unavailable for {bidder}: {e}");
                    continue;
                }
                Err(_) => {
                    debug!(key = %bid_key, "Route watch for {bidder} timed out");
                    continue;
                }
            };
            let (bidder, tx) = (bidder.clone(), tx.clone());
            forwarders.spawn(async move {
                while let Some(change) = watch.recv().await {
                    let route_blob = change
                        .value_for(bid_subkeys::MPC_ROUTE)
                        .filter(|data| !data.is_empty())
                        .map(<[u8]>::to_vec);
                    let event = PeerRouteChange {
                        bidder: bidder.clone(),
                        route_blob,
                    };
                    if tx.send(event).await.is_err() {
                        break;
                    }
                }
            });
        }
        Self {
            events,
            _forwarders: forwarders,
        }
    }

    /// Next route change; pends forever if nothing is being watched.
    pub async fn next(&mut self) -> PeerRouteChange {
        match self.events.recv().await {
            Some(event) => event,
            None => std::future::pending().await,
        }
    }
}

impl PeerRouteChange {
    /// The route blob inside the notification's `MpcRouteEntry`, if any.
    pub fn decode_blob(&self) -> MarketResult<Option<Vec<u8>>> {
        self.route_blob
            .as_deref()
            .map(|data| MpcRouteEntry::from_bytes(data).map(|entry| entry.route_blob))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::{make_test_public_key, SharedDhtHandle};
    use std::time::Duration;

    #[tokio::test]
    async fn forwards_route_subkey_changes_with_value() {
        let shared = SharedDhtHandle::new();
        let peer = shared.create_party_view(make_test_public_key(1));
        let me = shared.create_party_view(make_test_public_key(2));
        let record = peer.create_record().await.unwrap();
        let bidder = make_test_public_key(1);

        let mut watches = PeerRouteWatches::new(&me, &[(bidder.clone(), record.key.clone())]).await;

        peer.set_subkey(&record, 0, b"unwatched".to_vec())
            .await
            .unwrap();
        peer.set_subkey(&record, bid_subkeys::MPC_ROUTE, b"route".to_vec())
            .await
            .unwrap();

        let change = tokio::time::timeout(Duration::from_secs(1), watches.next())
            .await
            .expect("route change delivered");
        assert_eq!(change.bidder, bidder);
        assert_eq!(change.route_blob.as_deref(), Some(&b"route"[..]));
    }

    #[tokio::test]
    async fn expired_watch_requests_reread() {
        let shared = SharedDhtHandle::new();
        let peer = shared.create_party_view(make_test_public_key(1));
        let me = shared.create_party_view(make_test_public_key(2));
        let record = peer.create_record().await.unwrap();
        let mut watches =
            PeerRouteWatches::new(&me, &[(make_test_public_key(1), record.key.clone())]).await;

        assert_eq!(me.expire_watch(&record.key), 1);
        let change = tokio::time::timeout(Duration::from_secs(1), watches.next())
            .await
            .expect("refetch delivered");
        assert_eq!(change.route_blob, None);
    }

    #[tokio::test]
    async fn unwatchable_records_are_skipped() {
        let me = SharedDhtHandle::new().create_party_view(make_test_public_key(2));
        let missing = crate::mocks::make_test_record_key(404);
        let mut watches = PeerRouteWatches::new(&me, &[(make_test_public_key(1), missing)]).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), watches.next())
                .await
                .is_err(),
            "nothing watched, so next() pends"
        );
    }
}
