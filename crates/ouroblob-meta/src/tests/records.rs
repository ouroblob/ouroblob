//! What every implementation must do. `meta_tests!` runs it on one.

use super::*;
use crate::Cluster as _;
use crate::meta::tests::Cluster;
use crate::meta::tests::soon;

/// Returns the start of keys that no other test uses.
fn new_prefix(cluster: &impl Cluster) -> String {
    format!("test:{}:", cluster.unique())
}

async fn value(records: &impl Records, key: &str) -> Option<Bytes> {
    records.record_get(key).await.expect("reads it").map(|record| record.value)
}

pub(crate) async fn test_a_record_changes_only_from_the_expected_version(cluster: &impl Cluster) {
    let store = cluster.join().await;
    let key = new_prefix(cluster);
    let put = async |value: &str, expected| {
        store.record_put(&key, value.into(), expected).await.expect("the store works")
    };
    assert_eq!(store.record_get(&key).await.expect("reads it"), None);
    let first = put("1", None).await.expect("it isn't there");
    assert_eq!(put("2", None).await, None, "it is there");
    let second = put("2", Some(first)).await.expect("it is as expected");
    assert_eq!(put("3", Some(first)).await, None, "it has changed");
    let found = StoredRecord { key: key.clone(), value: "2".into(), version: second };
    assert_eq!(store.record_get(&key).await.expect("reads it"), Some(found.clone()));
    let (dated, written_ms) = store.record_get_dated(&key).await.expect("reads it").expect("it is there");
    let now_ms = store.store_time().await.expect("it has a clock");
    assert!(dated == found && now_ms - written_ms < 60_000, "{written_ms} is not a moment before {now_ms}");

    assert!(!store.record_delete(&key, first).await.expect("the store works"), "it has changed");
    assert!(store.record_delete(&key, second).await.expect("the store works"));
    assert!(!store.record_delete(&key, second).await.expect("the store works"), "it is gone");
    assert_eq!(put("4", Some(second)).await, None, "it is gone");
    let again = put("2", None).await.expect("it isn't there");
    assert_ne!(again, second, "a version is never used again");
}

pub(crate) async fn test_records_are_listed_in_the_order_of_the_bytes(cluster: &impl Cluster) {
    let store = cluster.join().await;
    let prefix = new_prefix(cluster);
    let ends = ["", "\0", "\u{1}a", " ", "A", "a", "a\0", "aa", "b", "é", "\u{ffff}", "\u{10ffff}"];
    let keys = ends.map(|end| format!("{prefix}{end}"));
    for key in keys.iter().rev() {
        store.record_put(key, key.clone().into_bytes(), None).await.expect("writes it");
    }
    let end = format!("{};", prefix.trim_end_matches(':'));
    let list = async |start: &str, end: &str, limit| -> Vec<String> {
        let found = store.record_scan(start, end, limit).await.expect("lists them");
        assert!(found.iter().all(|record| record.key.as_bytes() == record.value));
        found.into_iter().map(|record| record.key).collect()
    };
    assert_eq!(list(&prefix, &end, 100).await, keys);
    assert_eq!(list(&prefix, &end, 5).await, keys[..5]);
    assert_eq!(list(&keys[3], &keys[9], 100).await, keys[3..9]);
    assert_eq!(list(&keys[9], &keys[3], 100).await, [""; 0]);
    assert_eq!(list(&prefix, &end, 0).await, [""; 0]);
}

pub(crate) async fn test_own_writes_are_remembered_and_others_heard_of(cluster: &impl Cluster) {
    let (writer, reader) = (cluster.join().await, cluster.join().await);
    let key = new_prefix(cluster);
    let mut version = None;
    for number in 0..5 {
        let text = number.to_string();
        version = writer.record_put(&key, text.clone().into(), version).await.expect("writes it");
        let expected = Some(Bytes::from(text));
        assert_eq!(writer.record_get_cached(&key).await.expect("reads it"), expected);
        assert_eq!(value(&reader, &key).await, expected);
        soon(async || reader.record_get_cached(&key).await.expect("reads it") == expected).await;
    }
    writer.record_delete(&key, version.expect("was written")).await.expect("deletes it");
    assert_eq!(writer.record_get_cached(&key).await.expect("reads it"), None);
    soon(async || reader.record_get_cached(&key).await.expect("reads it").is_none()).await;
}

pub(crate) async fn test_only_one_of_two_changes_of_the_same_version_is_done(cluster: &impl Cluster) {
    let stores = [cluster.join().await, cluster.join().await];
    for round in 0..200 {
        let key = new_prefix(cluster);
        let version = stores[0].record_put(&key, "1".into(), None).await.expect("works").expect("is new");
        let (store, other) = (stores[0].clone(), stores[round % 2].clone());
        let (first, second) = (key.clone(), key.clone());
        let put =
            compio::runtime::spawn(async move { store.record_put(&first, "2".into(), Some(version)).await });
        let delete = compio::runtime::spawn(async move { other.record_delete(&second, version).await });
        let put = put.await.expect("no panic").expect("works").is_some();
        let deleted = delete.await.expect("no panic").expect("works");
        let left = value(&stores[0], &key).await.is_some();
        assert_eq!((put, left), (!deleted, !deleted), "{round}");
    }
}
