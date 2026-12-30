//! What a commit does when the answer to its write is lost. `catalog_tests!` runs it on
//! each implementation.

#[path = "lossy.rs"]
mod lossy;

use lossy::Lossy;
use lossy::Lost;

use ouroblob_types::Uuid;

use super::*;
use crate::ChunkOwner;
use crate::Condition;
use crate::Contents;
use crate::NewObject;
use crate::NewUpload;
use crate::ObjectRecord;
use crate::catalog::tests::Store;
use crate::catalog::tests::chunk;
use crate::catalog::tests::etag_of;
use crate::catalog::tests::new_bucket;
use crate::catalog::tests::object;
use crate::encoding::decode_object;
use crate::encoding::encode_object;
use crate::upload::tests::complete;
use crate::upload::tests::part;
use crate::upload::tests::read;
use crate::upload::tests::start;

const LOST: [Lost; 3] = [Lost::Error, Lost::Away, Lost::Repeated];

/// Commits object 1 and loses the answer, while another process does something.
async fn commit_and_lose<S: Store>(
    store: &S,
    lost: Lost,
    condition: Condition<'_>,
    meanwhile: impl AsyncFnOnce(RecordCatalog<S::Records>, String) + 'static,
) -> (Result<(), Error>, Option<String>) {
    let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
    let catalog = RecordCatalog::new(lossy.clone());
    let bucket = new_bucket(store, &other).await;
    if condition != Condition::IfNotExists {
        other.object_commit(&bucket, "a", object(0), Condition::None).await.expect("writes it");
    }
    let (process, of) = (other.clone(), bucket.clone());
    lossy.lose("object:", lost, async move { meanwhile(process, of).await });
    let result = catalog.object_commit(&bucket, "a", object(1), condition).await;
    assert!(!lossy.is_waiting());
    (result.map(|_| ()), etag_of(&other, &bucket, "a", Read::Fresh).await)
}

const CONDITIONS: [Condition<'static>; 3] =
    [Condition::None, Condition::IfNotExists, Condition::IfMatch("0")];

fn text(text: &str) -> Option<String> {
    Some(text.to_owned())
}

pub(crate) async fn test_a_commit_whose_answer_is_lost_has_worked<S: Store>(store: &S) {
    for (lost, condition) in LOST.iter().flat_map(|lost| CONDITIONS.map(|condition| (*lost, condition))) {
        let (result, found) = commit_and_lose(store, lost, condition, async |_, _| {}).await;
        assert!(result.is_ok(), "{lost:?} {condition:?}: {result:?}");
        assert_eq!(found, text("1"));
    }
}

pub(crate) async fn test_a_commit_never_comes_back_over_a_later_one<S: Store>(store: &S) {
    for (lost, condition) in LOST.iter().flat_map(|lost| CONDITIONS.map(|condition| (*lost, condition))) {
        let replace = async |other: RecordCatalog<S::Records>, bucket: String| {
            let commit = other.object_commit(&bucket, "a", object(2), Condition::IfMatch("1"));
            commit.await.expect("sees the first one");
        };
        let (result, found) = commit_and_lose(store, lost, condition, replace).await;
        // The later one says that it was there
        assert!(result.is_ok(), "{lost:?} {condition:?}: {result:?}");
        assert_eq!(found, text("2"), "{lost:?} {condition:?}");
    }
}

pub(crate) async fn test_a_commit_does_not_bring_back_what_was_deleted<S: Store>(store: &S) {
    for (lost, condition) in LOST.iter().flat_map(|lost| CONDITIONS.map(|condition| (*lost, condition))) {
        let delete = async |other: RecordCatalog<S::Records>, bucket: String| {
            other.object_delete(&bucket, "a", None).await.expect("deletes it");
        };
        let (result, found) = commit_and_lose(store, lost, condition, delete).await;
        match (condition, lost) {
            // Nobody can tell whether it was ever there
            (Condition::None, _) => assert!(matches!(result, Err(Error::Busy)), "{lost:?}: {result:?}"),
            (Condition::IfNotExists, Lost::Error | Lost::Away) => {
                assert!(matches!(result, Err(Error::Meta(_))))
            }
            _ => assert!(matches!(result, Err(Error::Conflict)), "{lost:?} {condition:?}: {result:?}"),
        }
        assert_eq!(found, None, "{lost:?} {condition:?}");
    }
}

pub(crate) async fn test_an_object_from_an_upload_never_comes_back_either(store: &impl Store) {
    for (lost, condition) in LOST.iter().flat_map(|lost| CONDITIONS.map(|condition| (*lost, condition))) {
        // The first call may give up, and then the client completes it again
        for patience in [Duration::from_secs(10), Duration::ZERO] {
            let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
            let catalog = RecordCatalog { patience, ..RecordCatalog::new(lossy.clone()) };
            let bucket = new_bucket(store, &other).await;
            if condition != Condition::IfNotExists {
                other.object_commit(&bucket, "a", object(0), Condition::None).await.expect("writes it");
            }
            let upload = start(&other, &bucket, "a", &[(1, 10)]).await;
            let id = other.bucket_known(&bucket).await.expect("it is there").id;
            let process = store.records().await;
            // Its process stops before it cleans up after the object from the upload
            let replace = async move {
                let key = format!("object:{id}:a");
                let found = Records::record_get(&process, &key).await;
                let found = found.expect("reads it").expect("it is there");
                let made = decode_object(&key, &found.value).expect("an object");
                let newer = ObjectRecord {
                    id: Uuid::new_v4(),
                    etag: "2".into(),
                    contents: Contents::Chunks(vec![chunk(2)]),
                    replaced: vec![made.id, upload],
                    ..made
                };
                let value = encode_object(&newer, &[]);
                let put = Records::record_put(&process, &key, value, Some(found.version));
                assert!(put.await.expect("works").is_some());
            };
            lossy.lose("object:", lost, replace);
            let parts = [(1, "10".to_owned())];
            let complete = async || {
                let etag = "whole".to_owned();
                catalog.upload_complete(&bucket, "a", upload, &parts, etag, None, condition).await
            };
            let mut result = complete().await;
            assert!(!lossy.is_waiting());
            let has_given_up = matches!(result, Err(Error::Meta(_)));
            if has_given_up {
                result = complete().await;
            }
            match condition {
                _ if !has_given_up => assert!(result.is_ok(), "{lost:?}: {result:?}"),
                Condition::None => assert!(matches!(result, Err(Error::Busy)), "{lost:?}: {result:?}"),
                _ => assert!(matches!(result, Err(Error::Conflict)), "{lost:?} {condition:?}: {result:?}"),
            }
            assert_eq!(read(&other, &bucket, "a").await, Some(vec![chunk(2)]), "{lost:?} {condition:?}");
            // The second call can't know what has become of the first one
            let found = other.upload_get(&bucket, "a", upload).await.expect("reads it");
            assert_eq!(found.is_some(), has_given_up);
        }
    }
}

pub(crate) async fn test_a_part_never_comes_back_over_a_later_one(store: &impl Store) {
    for lost in LOST {
        for replaced in [false, true] {
            let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
            let catalog = RecordCatalog::new(lossy.clone());
            let bucket = new_bucket(store, &other).await;
            let upload = start(&other, &bucket, "a", &[(1, 10)]).await;
            let (process, of) = (other.clone(), bucket.clone());
            lossy.lose("part:", lost, async move {
                if replaced {
                    process.part_commit(&of, "a", upload, 1, part(12)).await.expect("writes it");
                }
            });
            catalog.part_commit(&bucket, "a", upload, 1, part(11)).await.expect("works");
            assert!(!lossy.is_waiting());
            let parts = other.part_list(&bucket, "a", upload, 0, 10).await.expect("lists them");
            let etags: Vec<_> = parts.into_iter().map(|(_, found)| found.part.etag).collect();
            assert_eq!(etags, [if replaced { "12" } else { "11" }], "{lost:?}");
        }
    }
}

pub(crate) async fn test_a_new_bucket_is_written_into_by_those_who_remember_the_old_one(store: &impl Store) {
    let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
    let catalog = RecordCatalog::new(lossy.clone());
    let bucket = new_bucket(store, &other).await;
    let owner = async || {
        let id = other.bucket_get(&bucket, Read::Fresh).await.expect("reads it").expect("it is there").id;
        ChunkOwner::object(id, "a").expect("a good name")
    };
    let old = owner().await;
    let key = key::bucket(&bucket).expect("a good name");
    let stale = lossy.record_get(&key).await.expect("reads it").expect("it is there");
    lossy.remember(stale.clone());
    other.bucket_delete(&bucket).await.expect("it is empty");
    other.bucket_create(&bucket).await.expect("creates it");
    let new = owner().await;

    let commit = async |owner| {
        let object = NewObject { owner, ..object(1) };
        catalog.object_commit(&bucket, "a", object, Condition::None).await
    };
    // Its chunks are for the old one
    let result = commit(Some(old)).await;
    assert!(matches!(result, Err(Error::NoSuchBucket { .. })), "{result:?}");
    for owner in [None, Some(new)] {
        lossy.remember(stale.clone());
        commit(owner).await.expect("the bucket is there");
        assert_eq!(etag_of(&other, &bucket, "a", Read::Fresh).await, text("1"));
    }
    lossy.remember(stale.clone());
    let upload = catalog.upload_create(&bucket, "b", NewUpload::default()).await.expect("starts it");
    assert!(other.upload_get(&bucket, "b", upload).await.expect("reads it").is_some());

    lossy.remember(stale.clone());
    other.upload_abort(&bucket, "b", upload).await.expect("aborts it");
    other.object_delete(&bucket, "a", None).await.expect("deletes it");
    other.bucket_delete(&bucket).await.expect("it is empty");
    let result = commit(None).await;
    assert!(matches!(result, Err(Error::NoSuchBucket { .. })), "{result:?}");
}

pub(crate) async fn test_a_part_is_found_also_if_it_is_remembered_from_before_the_object(store: &impl Store) {
    let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
    let catalog = RecordCatalog::new(lossy.clone());
    let bucket = new_bucket(store, &other).await;
    let upload = start(&other, &bucket, "a", &[(1, 10)]).await;
    let key = key::part(upload, 1).expect("a good number");
    lossy.remember(lossy.record_get(&key).await.expect("reads it").expect("it is there"));
    complete(&other, &bucket, "a", upload, &[(1, 10)]).await.expect("completes it");
    let made = catalog.object_get(&bucket, "a", Read::Cached).await.expect("reads it").expect("is there");
    let Contents::Parts { parts, .. } = made.contents else { panic!("it is from an upload") };
    let found = catalog.part_get(upload, &parts[0], Read::Cached).await.expect("reads it");
    assert_eq!(found.map(|found| found.part), Some(part(10)));
}
