//! DHT layer tests against an offline (never attached) Veilid node.
//!
//! Records are created, opened, written and watched in the node's local
//! store, which exercises the real open/close and watch bookkeeping that a
//! mock would hide, without touching the network.

use std::time::Duration;

use veilid_core::{ValueSubkeyRangeSet, VeilidValueChange};

use super::*;
use crate::mocks::OfflineVeilid;

/// Offline, pending writes never flush: don't wait the production 10 s.
fn offline_dht(veilid: &OfflineVeilid) -> DHTOperations {
    DHTOperations::new(veilid.api.clone()).with_flush_timeout(Duration::from_millis(20))
}

/// Wait (bounded) for a condition driven by a spawned task.
async fn eventually(mut cond: impl FnMut() -> bool) -> bool {
    for _ in 0..200 {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cond()
}

/// A fresh record with every subkey written once.
///
/// Offline, a read of a subkey this node never stored asks the network and
/// fails with `TryAgain`; a written one is served from the local store.
async fn created(dht: &DHTOperations) -> OwnedDHTRecord {
    let record = dht.create_dht_record().await.unwrap();
    assert!(
        !dht.records().is_open(&record.key),
        "create releases its handle"
    );
    let handle = dht
        .records()
        .open_write(&record.key, record.owner.clone())
        .await
        .unwrap();
    for subkey in 0..u32::from(DHT_SUBKEY_COUNT) {
        handle.set(subkey, Vec::new()).await.unwrap();
    }
    handle.release().await;
    record
}

#[tokio::test]
async fn instances_on_one_node_share_a_pool() {
    let veilid = OfflineVeilid::start().await;
    let a = offline_dht(&veilid);
    let b = offline_dht(&veilid);
    let record = created(&a).await;

    let held = a.records().open_read(&record.key).await.unwrap();
    assert!(b.records().is_open(&record.key));
    held.release().await;
    assert!(!b.records().is_open(&record.key));
    veilid.shutdown().await;
}

#[tokio::test]
async fn nodes_in_one_process_have_separate_pools() {
    let one = OfflineVeilid::start().await;
    let two = OfflineVeilid::start().await;
    let a = offline_dht(&one);
    let b = offline_dht(&two);
    let record = created(&a).await;
    let held = a.records().open_read(&record.key).await.unwrap();
    assert_eq!(a.records().open_count(), 1);
    assert_eq!(b.records().open_count(), 0);
    held.release().await;
    one.shutdown().await;
    two.shutdown().await;
}

#[tokio::test]
async fn read_and_rmw_share_an_open_record_and_close_after_the_last_user() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let record = created(&dht).await;

    // A long-lived reader keeps the record open across other operations...
    let reader = dht.records().open_read(&record.key).await.unwrap();
    dht.read_modify_write_subkey(&record, 0, |_| Ok(b"v1".to_vec()))
        .await
        .unwrap();
    assert!(dht.records().is_open(&record.key));
    // ...which see the same open record (now re-opened with the writer).
    assert_eq!(
        reader.get(0, false).await.unwrap().unwrap().data(),
        b"v1".as_slice()
    );
    assert_eq!(
        dht.get_value_at_subkey(&record.key, 0, false)
            .await
            .unwrap(),
        Some(b"v1".to_vec())
    );

    reader.release().await;
    assert!(!dht.records().is_open(&record.key));
    assert_eq!(dht.records().open_count(), 0);
    veilid.shutdown().await;
}

#[tokio::test]
async fn dropped_handle_closes_in_the_background() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let record = created(&dht).await;
    let handle = dht.records().open_read(&record.key).await.unwrap();
    let clone = handle.clone();
    drop(handle);
    assert!(dht.records().is_open(&record.key), "clone still holds it");
    drop(clone);
    assert!(eventually(|| !dht.records().is_open(&record.key)).await);
    veilid.shutdown().await;
}

#[tokio::test]
async fn write_upgrades_a_read_only_open_in_place() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let record = created(&dht).await;

    let reader = dht.records().open_read(&record.key).await.unwrap();
    assert!(reader.writer().is_none());
    assert!(
        reader.set(0, b"x".to_vec()).await.is_err(),
        "read-only handle"
    );

    let writer = dht
        .records()
        .open_write(&record.key, record.owner.clone())
        .await
        .unwrap();
    writer.set(0, b"w".to_vec()).await.unwrap();
    assert_eq!(
        reader.get(0, false).await.unwrap().unwrap().data(),
        b"w".as_slice()
    );
    writer.release().await;
    reader.release().await;
    veilid.shutdown().await;
}

#[tokio::test]
async fn concurrent_read_modify_writes_do_not_lose_updates() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let record = created(&dht).await;

    let append = |byte: u8| {
        let dht = dht.clone();
        let record = record.clone();
        async move {
            dht.read_modify_write_subkey(&record, 1, |current| {
                let mut v = current.unwrap_or_default();
                v.push(byte);
                Ok(v)
            })
            .await
        }
    };
    let results = futures::future::join_all((0..8u8).map(append)).await;
    assert!(results.iter().all(Result::is_ok));

    let mut value = dht
        .get_value_at_subkey(&record.key, 1, false)
        .await
        .unwrap()
        .unwrap();
    value.sort_unstable();
    assert_eq!(value, (0..8u8).collect::<Vec<_>>());
    veilid.shutdown().await;
}

#[tokio::test]
async fn failed_transform_releases_the_record() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let record = created(&dht).await;
    let err = dht
        .read_modify_write_subkey(&record, 0, |_| Err(MarketError::Validation("no".into())))
        .await;
    assert!(err.is_err());
    assert!(!dht.records().is_open(&record.key));
    let too_big = dht
        .read_modify_write_subkey(&record, 0, |_| Ok(vec![0; MAX_DHT_VALUE_SIZE + 1]))
        .await;
    assert!(too_big.is_err());
    assert!(!dht.records().is_open(&record.key));
    veilid.shutdown().await;
}

#[tokio::test]
async fn delete_and_close_all_retire_open_records() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let first = created(&dht).await;
    let second = created(&dht).await;
    let held_first = dht.records().open_read(&first.key).await.unwrap();
    let held_second = dht.records().open_read(&second.key).await.unwrap();

    dht.delete_dht_record(&first.key).await.unwrap();
    assert!(!dht.records().is_open(&first.key));
    assert_eq!(dht.close_all().await, 1);
    assert_eq!(dht.records().open_count(), 0);
    // Releasing handles to retired records is harmless.
    held_first.release().await;
    held_second.release().await;
    veilid.shutdown().await;
}

fn value_change(key: &RecordKey, subkeys: ValueSubkeyRangeSet, count: u32) -> VeilidValueChange {
    VeilidValueChange {
        key: key.clone(),
        subkeys,
        count,
        value: None,
    }
}

#[tokio::test]
async fn value_changes_reach_watchers_of_that_record() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let record = created(&dht).await;
    let other = created(&dht).await;

    let mut watch = dht
        .watch_dht_values(&record.key, ValueSubkeyRangeSet::single(1))
        .await
        .unwrap();
    assert!(
        dht.records().is_open(&record.key),
        "watched record stays open"
    );

    dht.handle_value_change(&value_change(&other.key, ValueSubkeyRangeSet::single(1), 9));
    dht.handle_value_change(&value_change(
        &record.key,
        ValueSubkeyRangeSet::single(0),
        9,
    ));
    assert!(
        watch.try_recv().is_none(),
        "other record / unwatched subkey"
    );

    dht.handle_value_change(&value_change(
        &record.key,
        ValueSubkeyRangeSet::single(1),
        9,
    ));
    let change = watch.recv().await.unwrap();
    assert_eq!(change.key, record.key);
    assert_eq!(change.subkeys, ValueSubkeyRangeSet::single(1));
    veilid.shutdown().await;
}

#[tokio::test]
async fn dead_watch_is_rearmed_and_subscribers_reread() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let record = created(&dht).await;
    let mut watch = dht
        .watch_dht_values(&record.key, ValueSubkeyRangeSet::single_range(0, 1))
        .await
        .unwrap();

    // Empty subkeys: the watch died without a change to report.
    dht.handle_value_change(&value_change(&record.key, ValueSubkeyRangeSet::new(), 0));
    let change = tokio::time::timeout(Duration::from_secs(2), watch.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(change.subkeys, ValueSubkeyRangeSet::single_range(0, 1));
    assert!(change.value.is_none(), "re-read request");
    assert!(dht.node.watches.watched_subkeys(&record.key).is_some());
    veilid.shutdown().await;
}

#[tokio::test]
async fn last_unsubscribe_cancels_the_watch_and_closes_the_record() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let record = created(&dht).await;
    let a = dht
        .watch_dht_values(&record.key, ValueSubkeyRangeSet::single(0))
        .await
        .unwrap();
    let b = dht
        .watch_dht_values(&record.key, ValueSubkeyRangeSet::single(1))
        .await
        .unwrap();
    assert_eq!(
        dht.node.watches.watched_subkeys(&record.key),
        Some(ValueSubkeyRangeSet::single_range(0, 1)),
        "watch widened to cover both subscribers"
    );
    drop(a);
    assert!(dht.records().is_open(&record.key));
    drop(b);
    assert!(dht.node.watches.watched_subkeys(&record.key).is_none());
    assert!(eventually(|| !dht.records().is_open(&record.key)).await);
    veilid.shutdown().await;
}

#[tokio::test]
async fn wait_until_online_times_out_when_never_attached() {
    let veilid = OfflineVeilid::start().await;
    let dht = offline_dht(&veilid);
    let err = dht
        .wait_until_online(Duration::from_millis(50))
        .await
        .unwrap_err();
    assert!(matches!(err, MarketError::Timeout(_)), "{err:?}");
    veilid.shutdown().await;
}

#[tokio::test]
async fn fetch_when_visible_retries_until_a_value_appears() {
    let mut reads = 0;
    let value = fetch_when_visible("record", Duration::from_secs(20), || {
        reads += 1;
        let read = match reads {
            1 => Err(MarketError::Dht("Key not found".into())),
            2 => Ok(None),
            _ => Ok(Some(reads)),
        };
        async move { read }
    })
    .await
    .unwrap();
    assert_eq!(value, 3);
}

#[tokio::test]
async fn fetch_when_visible_gives_up_with_the_last_error() {
    let err = fetch_when_visible::<(), _, _>("bid record", Duration::from_millis(10), || async {
        Ok(None)
    })
    .await
    .unwrap_err();
    assert!(matches!(err, MarketError::NotFound(m) if m.contains("bid record")));
}
