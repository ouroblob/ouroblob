//! Objects and uploads that are deleted once they are old.

use std::cell::Cell;
use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use ouroblob_meta::MemoryStore;
use ouroblob_meta::now_ms;

use super::*;
use crate::BucketChange;
use crate::Condition;
use crate::Contents;
use crate::MemoryCatalog;
use crate::NewUpload;
use crate::catalog::tests::object;
use crate::encoding::encode_object;
use crate::encoding::encode_upload;
use crate::list::tests::numbers;
#[cfg(compio_sim)]
use crate::upload::tests::complete;
#[cfg(compio_sim)]
use crate::upload::tests::part;

const BUCKET: &str = "photos";
const HOUR: u64 = 60 * 60 * 1000;
const DAY: u64 = 24 * HOUR;

fn rule() -> ExpiryRule {
    ExpiryRule { is_enabled: true, object_days: Some(2), ..ExpiryRule::default() }
}

fn bucket(rules: Vec<ExpiryRule>) -> BucketRecord {
    BucketRecord { id: Uuid::nil(), created_ms: 0, replicas: 3, cors: Vec::new(), expiry: rules }
}

/// Makes a catalog with a bucket that has these rules.
async fn catalog(rules: Vec<ExpiryRule>) -> MemoryCatalog {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    catalog.bucket_create(BUCKET).await.expect("creates it");
    catalog.bucket_configure(BUCKET, BucketChange::Expiry(rules)).await.expect("configures it");
    catalog
}

/// Writes an object, and makes it so many days old.
async fn write_old(catalog: &MemoryCatalog, name: &str, days: u64) {
    catalog.object_commit(BUCKET, name, object(1), Condition::None).await.expect("writes it");
    let bucket = catalog.bucket_known(BUCKET).await.expect("it is there").id;
    let key = key::object(bucket, name).expect("a good name");
    let mut found = catalog.object_find(&key).await.expect("reads it").expect("it is there");
    found.object.created_ms -= days * DAY;
    let value = encode_object(&found.object, &found.stored.value);
    let put = catalog.store.record_put(&key, value, Some(found.stored.version)).await;
    assert!(put.expect("works").is_some());
}

#[test]
fn test_things_last_until_the_end_of_a_day() {
    let written = 10 * DAY + 5 * HOUR;
    for (days, end) in [(1, 12 * DAY), (2, 13 * DAY)] {
        assert!(!is_due(written, days, end - 1));
        assert!(is_due(written, days, end));
    }
    assert!(!is_due(10 * DAY, 1, 11 * DAY - 1));
    assert!(is_due(10 * DAY, 1, 11 * DAY));
    assert!(!is_due(u64::MAX - 1, u32::MAX, 12 * DAY));
}

#[test]
fn test_a_rule_counts_for_what_fits_all_of_it() {
    let tags = |tags: &[(&str, &str)]| -> Headers {
        tags.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect()
    };
    let object = ObjectRecord {
        id: Uuid::nil(),
        created_ms: 0,
        size: 5,
        etag: String::new(),
        checksum: None,
        headers: Headers::new(),
        metadata: Headers::new(),
        tags: tags(&[("a", "1"), ("b", "2")]),
        tagged: None,
        replaced: Vec::new(),
        contents: Contents::Chunks(Vec::new()),
    };
    let upload = UploadRecord { created_ms: 0, upload: NewUpload::default() };
    for (rule, object_expires, upload_expires) in [
        (rule(), true, false),
        (ExpiryRule { is_enabled: false, upload_days: Some(1), ..rule() }, false, false),
        (ExpiryRule { object_days: Some(3), upload_days: Some(3), ..rule() }, false, false),
        (ExpiryRule { object_days: None, upload_days: Some(2), ..rule() }, false, true),
        (ExpiryRule { prefix: "logs/".into(), upload_days: Some(1), ..rule() }, true, true),
        (ExpiryRule { prefix: "logs/b".into(), upload_days: Some(1), ..rule() }, false, false),
        (ExpiryRule { tags: tags(&[("a", "1")]), ..rule() }, true, false),
        (ExpiryRule { tags: tags(&[("a", "1"), ("b", "2")]), ..rule() }, true, false),
        (ExpiryRule { tags: tags(&[("a", "2")]), ..rule() }, false, false),
        (ExpiryRule { tags: tags(&[("a", "1"), ("c", "")]), ..rule() }, false, false),
        (ExpiryRule { larger_than: Some(4), smaller_than: Some(6), ..rule() }, true, false),
        (ExpiryRule { larger_than: Some(5), ..rule() }, false, false),
        (ExpiryRule { smaller_than: Some(5), ..rule() }, false, false),
    ] {
        let bucket = bucket(vec![rule]);
        let is_expired = bucket.object_expiry("logs/a", &object, 2 * DAY).is_some();
        assert_eq!(is_expired, object_expires, "{:?}", bucket.expiry);
        let is_expired = bucket.upload_expiry("logs/a", &upload, 2 * DAY).is_some();
        assert_eq!(is_expired, upload_expires, "{:?}", bucket.expiry);
    }
    let off = ExpiryRule { is_enabled: false, ..rule() };
    assert!(bucket(vec![off, rule()]).object_expiry("a", &object, 2 * DAY).is_some(), "any of them counts");
    assert!(bucket(Vec::new()).object_expiry("a", &object, 2 * DAY).is_none());
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_only_old_objects_are_deleted_and_only_while_the_rule_is_there() {
    let catalog = catalog(vec![ExpiryRule { prefix: "logs/".into(), ..rule() }]).await;
    let expire = async |name| catalog.object_expire(BUCKET, name, now_ms()).await.expect("works");
    for (name, days) in [("logs/old", 4), ("logs/older", 9), ("logs/new", 1), ("other", 9)] {
        write_old(&catalog, name, days).await;
    }
    assert!(expire("logs/old").await);
    assert!(!expire("logs/old").await, "it is gone");
    assert!(!expire("logs/new").await && !expire("other").await);
    assert!(!catalog.object_expire("missing", "logs/older", now_ms()).await.expect("works"));
    catalog.bucket_configure(BUCKET, BucketChange::Expiry(Vec::new())).await.expect("configures it");
    assert!(!expire("logs/older").await);
    let left = catalog.object_list(BUCKET, "", "", "", 10).await.expect("lists them").objects;
    let left: Vec<_> = left.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(left, ["logs/new", "logs/older", "other"]);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_only_old_uploads_are_aborted() {
    let catalog = catalog(vec![ExpiryRule { upload_days: Some(3), ..rule() }]).await;
    let bucket = catalog.bucket_known(BUCKET).await.expect("it is there").id;
    for (days, expires) in [(5, true), (2, false)] {
        let upload = catalog.upload_create(BUCKET, "a", NewUpload::default()).await.expect("starts it");
        let object = key::object(bucket, "a").expect("a good name");
        let found = catalog.upload_find(&object, upload).await.expect("reads it");
        let (mut started, stored) = found.expect("it is there");
        started.record.created_ms -= days * DAY;
        let put = catalog
            .store
            .record_put(&stored.key, encode_upload(&started, &stored.value), Some(stored.version))
            .await;
        assert!(put.expect("works").is_some());

        let expire = async || catalog.upload_expire(BUCKET, "a", upload, now_ms()).await.expect("works");
        assert_eq!(expire().await, expires);
        assert!(!expire().await);
        let found = catalog.upload_get(BUCKET, "a", upload).await.expect("reads it");
        assert_eq!(found.is_none(), expires);
    }
}

/// The machine stands still for a while, at any moment, and the rule is gone meanwhile.
#[cfg(compio_sim)]
#[compio_sim::test]
async fn test_a_rule_that_was_read_long_ago_deletes_nothing() {
    for is_from_upload in [false, true] {
        rule_was_read_long_ago(is_from_upload).await;
    }
}

#[cfg(compio_sim)]
async fn rule_was_read_long_ago(is_from_upload: bool) {
    let (mut deleted, mut late) = (0, 0);
    for steps in 0..20 {
        let catalog = catalog(vec![rule()]).await;
        let is_there = async || catalog.object_get(BUCKET, "a", Read::Fresh).await.expect("works").is_some();
        if is_from_upload {
            let upload = catalog.upload_create(BUCKET, "a", NewUpload::default()).await.expect("starts it");
            catalog.part_commit(BUCKET, "a", upload, 1, part(10)).await.expect("writes it");
            // Nobody has cleaned up, so the upload has to end first
            let mut complete = pin!(complete(&catalog, BUCKET, "a", upload, &[(1, 10)]));
            while !is_there().await {
                let next = complete.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                assert!(next.is_pending(), "{next:?}");
            }
            let bucket = catalog.bucket_known(BUCKET).await.expect("it is there").id;
            let object = key::object(bucket, "a").expect("a good name");
            assert!(catalog.upload_find(&object, upload).await.expect("reads it").is_some());
        } else {
            write_old(&catalog, "a", 9).await;
        }
        // As if it was ten days later
        let mut expire = pin!(catalog.object_expire(BUCKET, "a", now_ms() + 10 * DAY));
        let is_done =
            (0..steps).any(|_| expire.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready());
        let was_there = is_there().await;
        catalog.bucket_configure(BUCKET, BucketChange::Expiry(Vec::new())).await.expect("configures it");
        compio::time::sleep(std::time::Duration::from_secs(60)).await;
        if !is_done {
            expire.await.expect("works");
        }
        late += u32::from(is_there().await != was_there);
        deleted += u32::from(!was_there);
    }
    assert!((1..20).contains(&deleted), "{deleted}");
    // Only if the delete was on its way already
    assert!(late <= 1, "{late}, {is_from_upload}");
}

#[cfg(compio_sim)]
#[compio_sim::test]
async fn test_a_rule_that_was_read_long_ago_aborts_nothing() {
    let (mut aborted, mut late) = (0, 0);
    for steps in 0..30 {
        let catalog = catalog(vec![ExpiryRule { upload_days: Some(3), ..rule() }]).await;
        let bucket = catalog.bucket_known(BUCKET).await.expect("it is there").id;
        let upload = catalog.upload_create(BUCKET, "a", NewUpload::default()).await.expect("starts it");
        let object = key::object(bucket, "a").expect("a good name");
        let is_there = async || catalog.upload_find(&object, upload).await.expect("reads it").is_some();
        // As if it was ten days later
        let mut expire = pin!(catalog.upload_expire(BUCKET, "a", upload, now_ms() + 10 * DAY));
        let is_done =
            (0..steps).any(|_| expire.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready());
        let was_there = is_there().await;
        catalog.bucket_configure(BUCKET, BucketChange::Expiry(Vec::new())).await.expect("configures it");
        compio::time::sleep(std::time::Duration::from_secs(60)).await;
        if !is_done {
            expire.await.expect("works");
        }
        late += u32::from(is_there().await != was_there);
        aborted += u32::from(!was_there);
    }
    assert!((1..30).contains(&aborted), "{aborted}");
    // Only if the delete was on its way already
    assert!(late <= 1, "{late}");
}

#[test]
fn test_an_object_that_replaces_an_old_one_stays() {
    let mut next = numbers();
    let mut context = Context::from_waker(Waker::noop());
    let mut counts = [0; 3];
    for round in 0..2000 {
        let mut start = pin!(async {
            let catalog = catalog(vec![rule()]).await;
            write_old(&catalog, "a", 9).await;
            catalog
        });
        let catalog = loop {
            if let Poll::Ready(catalog) = start.as_mut().poll(&mut context) {
                break catalog;
            }
        };
        let commit = async || catalog.object_commit(BUCKET, "a", object(2), Condition::None).await;
        let (mut is_busy, mut is_expired) = (Cell::new(false), Cell::new(false));
        let write = async {
            match commit().await {
                Ok(replaced) => assert!(replaced.is_some() || is_expired.get()),
                // Nobody was told that it is there
                Err(Error::Busy) => is_busy.set(true),
                Err(error) => panic!("{error}"),
            }
            if is_busy.get() {
                commit().await.expect("nobody else is there now");
            }
        };
        let expire =
            async { is_expired.set(catalog.object_expire(BUCKET, "a", now_ms()).await.expect("works")) };
        let mut running: Vec<Pin<Box<dyn Future<Output = ()>>>> = vec![Box::pin(write), Box::pin(expire)];
        while !running.is_empty() {
            let index = next(running.len());
            if running[index].as_mut().poll(&mut context).is_ready() {
                drop(running.swap_remove(index));
            }
        }
        drop(running);
        let (is_busy, is_expired) = (*is_busy.get_mut(), *is_expired.get_mut());
        assert!(is_expired || !is_busy, "{round}");
        for (count, is_so) in counts.iter_mut().zip([is_busy, is_expired, !is_expired]) {
            *count += u32::from(is_so);
        }
        let mut get = pin!(catalog.object_get(BUCKET, "a", Read::Fresh));
        let found = loop {
            if let Poll::Ready(found) = get.as_mut().poll(&mut context) {
                break found.expect("reads it");
            }
        };
        assert_eq!(found.map(|found| found.etag).as_deref(), Some("2"), "{round}");
    }
    assert!(counts.iter().all(|count| *count >= 100), "{counts:?}");
}
