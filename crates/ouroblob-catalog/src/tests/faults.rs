//! Every write of a few operations goes wrong once.

use std::time::Duration;

use ouroblob_meta::MemoryStore;
use ouroblob_meta::WriteFault;

use super::*;
use crate::Guards;
use crate::catalog::tests::chunk;
use crate::catalog::tests::object;
use crate::upload::tests::complete;
use crate::upload::tests::part;
use crate::upload::tests::read;

/// Does an operation, and does it again if the store was away.
async fn retry<T>(store: &MemoryStore, operation: impl AsyncFn() -> Result<T, Error>) -> Result<T, Error> {
    let mut result = operation().await;
    if matches!(result, Err(Error::Meta(_))) {
        store.set_away(false);
        result = operation().await;
    }
    store.set_away(false);
    result
}

/// Does all kinds of changes one after the other, and checks what is there.
async fn live(store: &MemoryStore, catalog: &MemoryCatalog) {
    let done = |result: Result<(), Error>| result.expect("works at last");
    let bucket = "abc";
    done(retry(store, async || catalog.bucket_create(bucket).await.map(|_| ())).await);
    let commit = async || catalog.object_commit(bucket, "a", object(1), Condition::None).await.map(|_| ());
    done(retry(store, commit).await);
    assert_eq!(read(catalog, bucket, "a").await, Some(vec![chunk(1)]));

    for data in [10, 20, 30] {
        let start = async || catalog.upload_create(bucket, "a", NewUpload::default()).await;
        let upload = retry(store, start).await.expect("works at last");
        for (number, data) in [(1, data + 1), (1, data), (2, data + 2), (3, data + 3)] {
            let commit = async || catalog.part_commit(bucket, "a", upload, number, part(data)).await;
            done(retry(store, commit).await);
        }
        if data == 30 {
            match retry(store, async || catalog.upload_abort(bucket, "a", upload).await).await {
                Ok(()) | Err(Error::NoSuchUpload { .. }) => {}
                Err(error) => panic!("another error: {error}"),
            }
        } else {
            let parts = [(1, data), (2, data + 2)];
            let complete = async || complete(catalog, bucket, "a", upload, &parts).await.map(|_| ());
            done(retry(store, complete).await);
            assert_eq!(read(catalog, bucket, "a").await, Some(vec![chunk(data), chunk(data + 2)]));
        }
    }
    assert_eq!(read(catalog, bucket, "a").await, Some(vec![chunk(20), chunk(22)]));
    done(retry(store, async || catalog.object_delete(bucket, "a", None).await.map(|_| ())).await);
    assert_eq!(read(catalog, bucket, "a").await, None);
}

/// Checks that the bucket can be deleted, and that nothing at all is left then.
async fn end(store: &MemoryStore, catalog: &MemoryCatalog) {
    let records = store.connect();
    retry(store, async || catalog.part_clean(Duration::ZERO).await).await.expect("works at last");
    retry(store, async || catalog.bucket_delete("abc").await).await.expect("works at last");
    let left = records.record_scan("", "\u{ff}", usize::MAX).await.expect("works");
    let left: Vec<_> = left.into_iter().map(|record| record.key).collect();
    assert!(
        left.iter()
            .all(|key| key.starts_with("config:") || key.starts_with("guard:") || key == "shelf:sequence"),
        "{left:?}"
    );
}

/// Goes through a whole life with each write failing in turn.
async fn fail_each_write(fault: WriteFault) {
    for after in 0.. {
        let store = MemoryStore::new();
        let catalog = RecordCatalog { patience: Duration::ZERO, ..RecordCatalog::new(store.connect()) };
        // Not one of their many writes. There are fewer of the old ones
        catalog.store.config_set(ouroblob_meta::CLUSTER_FORMAT, 2).await.expect("works");
        catalog.guards_check().await.expect("works");
        store.fail_write(after, fault);
        live(&store, &catalog).await;
        end(&store, &catalog).await;
        if store.clear_fault() {
            assert!(after > 30, "there are more writes than {after}");
            return;
        }
    }
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_lost_reply_changes_nothing() {
    fail_each_write(WriteFault::Repeated).await;
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_whatever_stops_in_the_middle_can_be_done_again() {
    fail_each_write(WriteFault::Away).await;
}
