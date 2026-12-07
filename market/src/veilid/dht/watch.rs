//! Fan-out of DHT value-change notifications to in-process subscribers.
//!
//! Veilid keeps one watch per record and reports changes as
//! `VeilidUpdate::ValueChange` on the node's update stream. [`WatchHub`]
//! turns that into per-record topics any number of tasks can subscribe to
//! ([`DhtWatch`]). It owns no Veilid state: the DHT layer
//! ([`crate::veilid::dht::DHTOperations::watch_dht_values`]) installs the
//! Veilid watch and hands each topic an idle hook that cancels it, and
//! `MockDht` publishes its simulated network's writes into the same hub.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::broadcast;
use tracing::debug;
use veilid_core::{OpaqueRecordKey, RecordKey, ValueSubkeyRangeSet};

/// Notifications buffered per topic before a slow subscriber lags.
const TOPIC_CAPACITY: usize = 64;

/// A change to watched subkeys of a DHT record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueChange {
    pub key: RecordKey,
    /// Subkeys that changed.
    pub subkeys: ValueSubkeyRangeSet,
    /// New data of the first subkey in `subkeys`, when Veilid sent it.
    ///
    /// `None` means "re-read `subkeys`": Veilid sends data for one subkey
    /// at most, and the hub reports missed notifications (a lagging
    /// subscriber, a watch that died) this way too.
    pub value: Option<Vec<u8>>,
}

impl ValueChange {
    /// The data for `subkey` if this change carries it.
    pub fn value_for(&self, subkey: u32) -> Option<&[u8]> {
        (self.subkeys.first() == Some(subkey))
            .then_some(self.value.as_deref())
            .flatten()
    }
}

/// Called once when a topic's last subscriber goes away.
pub type IdleHook = Box<dyn FnOnce() + Send>;

/// Per-record notification topics. Cheap to clone; clones share topics.
#[derive(Clone, Default)]
pub struct WatchHub {
    topics: Arc<Mutex<HashMap<OpaqueRecordKey, Topic>>>,
}

impl std::fmt::Debug for WatchHub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WatchHub")
            .field("topics", &self.topics.lock().len())
            .finish()
    }
}

struct Topic {
    key: RecordKey,
    /// Union of every subscriber's subkeys: what the Veilid watch must cover.
    subkeys: ValueSubkeyRangeSet,
    tx: broadcast::Sender<ValueChange>,
    subscribers: usize,
    on_idle: Option<IdleHook>,
}

impl WatchHub {
    pub fn new() -> Self {
        Self::default()
    }

    /// Subkeys currently watched on `key` (union over subscribers).
    pub fn watched_subkeys(&self, key: &RecordKey) -> Option<ValueSubkeyRangeSet> {
        self.topics
            .lock()
            .get(&key.opaque())
            .map(|topic| topic.subkeys.clone())
    }

    /// Records with at least one subscriber.
    pub fn watched_records(&self) -> Vec<RecordKey> {
        self.topics.lock().values().map(|t| t.key.clone()).collect()
    }

    /// Subscribe to changes of `subkeys` of `key`.
    ///
    /// `on_idle` is kept only if this creates the topic, and runs when its
    /// last subscriber is dropped. `resource` lives as long as the returned
    /// watch (e.g. a record handle keeping the record open).
    pub fn subscribe(
        &self,
        key: &RecordKey,
        subkeys: ValueSubkeyRangeSet,
        on_idle: Option<IdleHook>,
        resource: Option<Box<dyn Send + Sync>>,
    ) -> DhtWatch {
        let mut topics = self.topics.lock();
        let topic = topics.entry(key.opaque()).or_insert_with(|| Topic {
            key: key.clone(),
            subkeys: ValueSubkeyRangeSet::new(),
            tx: broadcast::channel(TOPIC_CAPACITY).0,
            subscribers: 0,
            on_idle,
        });
        topic.subkeys = topic.subkeys.union(&subkeys);
        topic.subscribers += 1;
        let rx = topic.tx.subscribe();
        drop(topics);
        DhtWatch {
            key: key.clone(),
            subkeys,
            rx,
            hub: self.clone(),
            _resource: resource,
        }
    }

    /// Deliver `change` to the subscribers of its record. Subkeys nobody
    /// watches are dropped. Returns how many subscribers it reached.
    pub fn publish(&self, change: ValueChange) -> usize {
        let Some((tx, watched)) = self.topic_sender(&change.key) else {
            return 0;
        };
        let watched = change.subkeys.intersect(&watched);
        if watched.is_empty() {
            return 0;
        }
        tx.send(narrow(change, &watched)).unwrap_or(0)
    }

    /// Tell every subscriber of `key` to re-read what it watches (changes
    /// may have been missed). Returns how many subscribers it reached.
    pub fn publish_refetch(&self, key: &RecordKey) -> usize {
        let Some((tx, subkeys)) = self.topic_sender(key) else {
            return 0;
        };
        tx.send(ValueChange {
            key: key.clone(),
            subkeys,
            value: None,
        })
        .unwrap_or(0)
    }

    fn topic_sender(
        &self,
        key: &RecordKey,
    ) -> Option<(broadcast::Sender<ValueChange>, ValueSubkeyRangeSet)> {
        self.topics
            .lock()
            .get(&key.opaque())
            .map(|topic| (topic.tx.clone(), topic.subkeys.clone()))
    }

    fn unsubscribe(&self, key: &RecordKey) {
        let on_idle = {
            let mut topics = self.topics.lock();
            let opaque = key.opaque();
            let Some(topic) = topics.get_mut(&opaque) else {
                return;
            };
            topic.subscribers = topic.subscribers.saturating_sub(1);
            if topic.subscribers > 0 {
                return;
            }
            topics.remove(&opaque).and_then(|topic| topic.on_idle)
        };
        if let Some(hook) = on_idle {
            hook();
        }
    }
}

/// Restrict `change` to `subkeys`, keeping the data only if it still
/// belongs to the first remaining subkey.
fn narrow(change: ValueChange, subkeys: &ValueSubkeyRangeSet) -> ValueChange {
    if &change.subkeys == subkeys {
        return change;
    }
    let value = if change.subkeys.first() == subkeys.first() {
        change.value
    } else {
        None
    };
    ValueChange {
        key: change.key,
        subkeys: subkeys.clone(),
        value,
    }
}

/// A subscription to value changes of one record. Dropping it unsubscribes;
/// the Veilid watch is cancelled when the record's last subscription goes.
pub struct DhtWatch {
    key: RecordKey,
    subkeys: ValueSubkeyRangeSet,
    rx: broadcast::Receiver<ValueChange>,
    hub: WatchHub,
    _resource: Option<Box<dyn Send + Sync>>,
}

impl std::fmt::Debug for DhtWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DhtWatch")
            .field("key", &self.key)
            .field("subkeys", &self.subkeys)
            .finish_non_exhaustive()
    }
}

impl DhtWatch {
    pub const fn key(&self) -> &RecordKey {
        &self.key
    }

    pub const fn subkeys(&self) -> &ValueSubkeyRangeSet {
        &self.subkeys
    }

    /// Next change to this subscription's subkeys; `None` once the hub is gone.
    ///
    /// A subscriber that fell behind gets one change with `value: None`
    /// covering all its subkeys instead of the notifications it missed.
    pub async fn recv(&mut self) -> Option<ValueChange> {
        loop {
            match self.rx.recv().await {
                Ok(change) => {
                    if let Some(change) = self.filter(change) {
                        return Some(change);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(missed)) => {
                    debug!(key = %self.key, missed, "DHT watch subscriber lagged; asking for a re-read");
                    return Some(ValueChange {
                        key: self.key.clone(),
                        subkeys: self.subkeys.clone(),
                        value: None,
                    });
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }

    /// A change already queued for this subscription, without waiting.
    pub fn try_recv(&mut self) -> Option<ValueChange> {
        loop {
            match self.rx.try_recv() {
                Ok(change) => {
                    if let Some(change) = self.filter(change) {
                        return Some(change);
                    }
                }
                Err(broadcast::error::TryRecvError::Lagged(_)) => {
                    return Some(ValueChange {
                        key: self.key.clone(),
                        subkeys: self.subkeys.clone(),
                        value: None,
                    });
                }
                Err(_) => return None,
            }
        }
    }

    fn filter(&self, change: ValueChange) -> Option<ValueChange> {
        let mine = change.subkeys.intersect(&self.subkeys);
        (!mine.is_empty()).then(|| narrow(change, &mine))
    }
}

impl Drop for DhtWatch {
    fn drop(&mut self) {
        self.hub.unsubscribe(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks::make_test_record_key;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn change(key: &RecordKey, subkey: u32, data: &[u8]) -> ValueChange {
        ValueChange {
            key: key.clone(),
            subkeys: ValueSubkeyRangeSet::single(subkey),
            value: Some(data.to_vec()),
        }
    }

    #[tokio::test]
    async fn fans_out_to_every_subscriber() {
        let hub = WatchHub::new();
        let key = make_test_record_key(1);
        let mut a = hub.subscribe(&key, ValueSubkeyRangeSet::single(0), None, None);
        let mut b = hub.subscribe(&key, ValueSubkeyRangeSet::single(0), None, None);

        assert_eq!(hub.publish(change(&key, 0, b"x")), 2);
        assert_eq!(a.recv().await.unwrap().value_for(0), Some(&b"x"[..]));
        assert_eq!(b.recv().await.unwrap().value_for(0), Some(&b"x"[..]));
    }

    #[tokio::test]
    async fn subscribers_only_see_their_subkeys() {
        let hub = WatchHub::new();
        let key = make_test_record_key(2);
        let mut zero = hub.subscribe(&key, ValueSubkeyRangeSet::single(0), None, None);
        let mut one = hub.subscribe(&key, ValueSubkeyRangeSet::single(1), None, None);
        assert_eq!(
            hub.watched_subkeys(&key),
            Some(ValueSubkeyRangeSet::single_range(0, 1))
        );

        hub.publish(change(&key, 1, b"one"));
        assert!(zero.try_recv().is_none());
        assert_eq!(one.try_recv().unwrap().value_for(1), Some(&b"one"[..]));

        // A multi-subkey change narrowed to subkey 1 must not carry subkey 0's data.
        hub.publish(ValueChange {
            key,
            subkeys: ValueSubkeyRangeSet::single_range(0, 1),
            value: Some(b"zero".to_vec()),
        });
        let got = one.try_recv().unwrap();
        assert_eq!(got.subkeys, ValueSubkeyRangeSet::single(1));
        assert_eq!(got.value, None);
        assert_eq!(zero.try_recv().unwrap().value_for(0), Some(&b"zero"[..]));
    }

    #[tokio::test]
    async fn unwatched_records_and_subkeys_are_dropped() {
        let hub = WatchHub::new();
        let key = make_test_record_key(3);
        assert_eq!(hub.publish(change(&key, 0, b"x")), 0);
        let _w = hub.subscribe(&key, ValueSubkeyRangeSet::single(0), None, None);
        assert_eq!(hub.publish(change(&key, 5, b"x")), 0);
    }

    #[tokio::test]
    async fn idle_hook_runs_once_after_last_subscriber() {
        let hub = WatchHub::new();
        let key = make_test_record_key(4);
        let fired = Arc::new(AtomicUsize::new(0));
        let hook = |fired: &Arc<AtomicUsize>| -> IdleHook {
            let fired = Arc::clone(fired);
            Box::new(move || {
                fired.fetch_add(1, Ordering::SeqCst);
            })
        };
        let a = hub.subscribe(
            &key,
            ValueSubkeyRangeSet::single(0),
            Some(hook(&fired)),
            None,
        );
        // Only the topic's creator installs the hook.
        let b = hub.subscribe(
            &key,
            ValueSubkeyRangeSet::single(0),
            Some(hook(&fired)),
            None,
        );
        drop(a);
        assert_eq!(fired.load(Ordering::SeqCst), 0);
        drop(b);
        assert_eq!(fired.load(Ordering::SeqCst), 1);
        assert!(hub.watched_subkeys(&key).is_none());
    }

    #[tokio::test]
    async fn lagging_subscriber_is_told_to_refetch() {
        let hub = WatchHub::new();
        let key = make_test_record_key(5);
        let mut w = hub.subscribe(&key, ValueSubkeyRangeSet::single(0), None, None);
        for i in 0..=TOPIC_CAPACITY {
            hub.publish(change(&key, 0, &[u8::try_from(i % 256).unwrap()]));
        }
        let got = w.recv().await.unwrap();
        assert_eq!(got.value, None);
        assert_eq!(got.subkeys, ValueSubkeyRangeSet::single(0));
    }

    #[tokio::test]
    async fn refetch_covers_all_watched_subkeys() {
        let hub = WatchHub::new();
        let key = make_test_record_key(6);
        let mut w = hub.subscribe(&key, ValueSubkeyRangeSet::single_range(0, 1), None, None);
        assert_eq!(hub.publish_refetch(&key), 1);
        let got = w.recv().await.unwrap();
        assert_eq!(got.subkeys, ValueSubkeyRangeSet::single_range(0, 1));
        assert!(got.value.is_none());
    }
}
