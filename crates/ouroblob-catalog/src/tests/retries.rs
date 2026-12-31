//! What a commit does when the answer to its write is lost. `catalog_tests!` runs it on
//! each implementation.

#[path = "lossy.rs"]
mod lossy;

use lossy::Lossy;
use lossy::Lost;

use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use super::*;
use crate::BucketChange;
use crate::BucketRecord;
use crate::ChunkOwner;
use crate::Condition;
use crate::Contents;
use crate::CorsRule;
use crate::Headers;
use crate::NewObject;
use crate::NewUpload;
use crate::ObjectRecord;
use crate::catalog::tests::Store;
use crate::catalog::tests::chunk;
use crate::catalog::tests::etag;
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

/// The object at "a" in a bucket, which another process changes at the next write of the first.
async fn overtake<S: Store>(
    store: &S,
    meanwhile: impl AsyncFnOnce(RecordCatalog<S::Records>, String) + 'static,
) -> (RecordCatalog<Lossy<S::Records>>, RecordCatalog<S::Records>, String) {
    let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
    let bucket = new_bucket(store, &other).await;
    other.object_commit(&bucket, "a", object(0), Condition::None).await.expect("writes it");
    let (process, of) = (other.clone(), bucket.clone());
    lossy.lose("object:", Lost::Overtaken, async move { meanwhile(process, of).await });
    (RecordCatalog::new(lossy), other, bucket)
}

pub(crate) async fn test_a_change_that_is_overtaken_is_done_after_that<S: Store>(store: &S) {
    for others in [1, 3] {
        let replace = async move |other: RecordCatalog<S::Records>, bucket: String| {
            for number in 0..others {
                let (new, last) = (object(10 * number + 10), (10 * number).to_string());
                let commit = other.object_commit(&bucket, "a", new, Condition::IfMatch(&last));
                commit.await.expect("nobody else was there");
            }
        };
        let (catalog, other, bucket) = overtake(store, replace).await;
        let replaced = catalog.object_commit(&bucket, "a", object(1), Condition::None).await;
        assert_eq!(etag(replaced.expect("writes it")), Some((10 * others).to_string()));
        assert_eq!(etag_of(&other, &bucket, "a", Read::Fresh).await, text("1"));

        let (catalog, other, bucket) = overtake(store, replace).await;
        let deleted = catalog.object_delete(&bucket, "a", None).await;
        assert_eq!(etag(deleted.expect("deletes it")), Some((10 * others).to_string()));
        assert_eq!(etag_of(&other, &bucket, "a", Read::Fresh).await, None);

        let (catalog, other, bucket) = overtake(store, replace).await;
        let upload = start(&other, &bucket, "a", &[(1, 10)]).await;
        let parts = [(1, "10".to_owned())];
        let complete =
            catalog.upload_complete(&bucket, "a", upload, &parts, "all".into(), None, Condition::None);
        complete.await.expect("completes it");
        assert_eq!(etag_of(&other, &bucket, "a", Read::Fresh).await, text("all"));
    }
}

pub(crate) async fn test_nobody_is_told_what_nobody_can_know<S: Store>(store: &S) {
    // More objects than a record remembers, or a new one after the old was deleted
    for is_deleted in [false, true] {
        let replace = async move |other: RecordCatalog<S::Records>, bucket: String| {
            if is_deleted {
                other.object_delete(&bucket, "a", None).await.expect("deletes it");
            }
            for _ in 0..if is_deleted { 1 } else { 9 } {
                other.object_commit(&bucket, "a", object(2), Condition::None).await.expect("writes it");
            }
        };
        let (catalog, other, bucket) = overtake(store, replace).await;
        let result = catalog.object_commit(&bucket, "a", object(1), Condition::None).await;
        assert!(matches!(result, Err(Error::Busy)), "{result:?}");
        assert_eq!(etag_of(&other, &bucket, "a", Read::Fresh).await, text("2"));

        let (catalog, other, bucket) = overtake(store, replace).await;
        let result = catalog.object_delete(&bucket, "a", None).await;
        // For a moment there was none, and that is all that a delete promises
        assert!(if is_deleted { result.is_ok() } else { matches!(result, Err(Error::Busy)) }, "{result:?}");
        assert_eq!(etag_of(&other, &bucket, "a", Read::Fresh).await, text("2"));

        let (catalog, other, bucket) = overtake(store, replace).await;
        let upload = start(&other, &bucket, "a", &[(1, 10)]).await;
        let parts = [(1, "10".to_owned())];
        let complete = async || {
            catalog.upload_complete(&bucket, "a", upload, &parts, "all".into(), None, Condition::None).await
        };
        // The upload stays, so the client can ask again until it is sure
        let results = [complete().await, complete().await, complete().await];
        assert!(matches!(results, [Err(Error::Busy), Err(Error::Busy), Ok(_)]), "{results:?}");
        assert_eq!(etag_of(&other, &bucket, "a", Read::Fresh).await, text("all"));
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

/// Two parts have the same number. What the one that is confirmed first has is 10, the other
/// one has 11.
pub(crate) async fn test_of_two_parts_that_one_counts_which_was_sent_last(store: &impl Store) {
    let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
    let catalog = RecordCatalog::new(lossy.clone());
    let bucket = new_bucket(store, &other).await;
    let complete = async |upload, number| {
        let found = complete(&other, &bucket, "a", upload, &[(1, number)]).await;
        assert!(found.is_ok() || matches!(found, Err(Error::InvalidPart { number: 1 })), "{found:?}");
        found.is_ok()
    };

    // The first is confirmed before the other is sent, whatever becomes of its answer
    for lost in LOST.map(Some).into_iter().chain([None]) {
        let upload = start(&other, &bucket, "a", &[(1, 10)]).await;
        if let Some(lost) = lost {
            lossy.lose("part:", lost, async {});
        }
        catalog.part_commit(&bucket, "a", upload, 1, part(11)).await.expect("writes it");
        assert!(!lossy.is_waiting());
        assert!(!complete(upload, 10).await, "{lost:?}");
        assert!(complete(upload, 11).await, "{lost:?}");
    }

    // Both are under way at the same time, so either can be the last, also one that nobody
    // waits for any more. Here it comes just before the other is written
    let upload = start(&other, &bucket, "a", &[]).await;
    let (process, of) = (other.clone(), bucket.clone());
    lossy.lose("part:", Lost::Overtaken, async move {
        process.part_commit(&of, "a", upload, 1, part(10)).await.expect("writes it");
    });
    catalog.part_commit(&bucket, "a", upload, 1, part(11)).await.expect("counts as if it was before");
    assert!(!lossy.is_waiting());
    assert!(!complete(upload, 11).await);
    assert!(complete(upload, 10).await);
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

pub(crate) async fn test_tags_change_without_the_object_and_never_come_back(store: &impl Store) {
    let tags = |value: &str| Headers::from([("key".to_owned(), value.to_owned())]);
    for lost in LOST {
        for case in ["alone", "tagged", "replaced", "deleted", "moved"] {
            let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
            let catalog = RecordCatalog::new(lossy.clone());
            let bucket = new_bucket(store, &other).await;
            let missing = catalog.object_tag(&bucket, "a", tags("none")).await;
            assert!(!missing.expect("the store works"));
            other.object_commit(&bucket, "a", object(1), Condition::None).await.expect("writes it");
            let get = async || other.object_get(&bucket, "a", Read::Fresh).await.expect("reads it");
            let before = get().await.expect("it is there");

            let (process, of) = (other.clone(), bucket.clone());
            let id = other.bucket_known(&bucket).await.expect("it is there").id;
            lossy.lose("object:", lost, async move {
                match case {
                    "tagged" => {
                        let tagged = process.object_tag(&of, "a", tags("other")).await;
                        assert!(tagged.expect("the store works"));
                    }
                    "replaced" => {
                        let new = process.object_commit(&of, "a", object(2), Condition::None).await;
                        assert_eq!(etag(new.expect("writes it")), text("1"));
                    }
                    "deleted" => {
                        process.object_delete(&of, "a", None).await.expect("deletes it").expect("was there");
                    }
                    "moved" => {
                        let owner = ChunkOwner::object(id, "a").expect("a good name");
                        let (old, new) = (chunk(1).offsets, chunk(3).offsets);
                        assert!(
                            process
                                .chunk_replace(&owner, &old, &new, Stopwatch::start(), MAX_WRITE_TIME)
                                .await
                                .expect("the store works")
                        );
                    }
                    _ => {}
                }
            });
            let tagged = catalog.object_tag(&bucket, "a", tags("own")).await;
            match case {
                "deleted" => assert!(matches!(tagged, Err(Error::Busy)), "{lost:?}: {tagged:?}"),
                _ => assert!(tagged.expect("the store works")),
            }
            assert!(!lossy.is_waiting());
            let after = get().await;
            let Some(after) = after else {
                assert_eq!(case, "deleted");
                continue;
            };
            let expected = match case {
                "tagged" => tags("other"),
                "replaced" => object(2).tags,
                _ => tags("own"),
            };
            assert_eq!(after.tags, expected, "{lost:?} {case}");
            let untagged = ObjectRecord { tags: before.tags.clone(), tagged: None, ..after };
            if ["alone", "tagged"].contains(&case) {
                assert_eq!(untagged, before, "nothing else has changed");
            }
        }
    }
}

pub(crate) async fn test_a_write_sees_an_object_whose_tags_change_as_the_same(store: &impl Store) {
    let (writer, other) = (store.join().await, store.join().await);
    let bucket = new_bucket(store, &writer).await;
    writer.object_commit(&bucket, "a", object(0), Condition::None).await.expect("writes it");
    let (tagger, of) = (other.clone(), bucket.clone());
    let tagging = compio::runtime::spawn(async move {
        for number in 0..100_u32 {
            let tags = Headers::from([("number".to_owned(), number.to_string())]);
            assert!(tagger.object_tag(&of, "a", tags).await.expect("the store works"));
        }
    });
    let mut last = 0;
    while !tagging.is_finished() || last < 20 {
        let condition = last.to_string();
        let commit = writer.object_commit(&bucket, "a", object(last + 1), Condition::IfMatch(&condition));
        let replaced = commit.await.expect("nobody else writes the object");
        assert_eq!(etag(replaced), Some(condition));
        last += 1;
    }
    tagging.await.expect("no panic");
}

fn cors(name: &str) -> Vec<CorsRule> {
    vec![CorsRule { id: Some(name.to_owned()), ..CorsRule::default() }]
}

pub(crate) async fn test_a_bucket_is_configured_and_never_as_before(store: &impl Store) {
    for lost in LOST {
        for case in ["alone", "configured", "written", "deleted", "created"] {
            let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
            let catalog = RecordCatalog::new(lossy.clone());
            let bucket = new_bucket(store, &other).await;
            let get = async || other.bucket_get(&bucket, Read::Fresh).await.expect("reads it");
            let before = get().await.expect("it is there");
            let (process, of) = (other.clone(), bucket.clone());
            lossy.lose("bucket:", lost, async move {
                match case {
                    "configured" => {
                        let change = BucketChange::Cors(cors("other"));
                        process.bucket_configure(&of, change).await.expect("configures it");
                    }
                    // It says that it is about to be deleted, and then that it is not
                    "written" => {
                        process.object_commit(&of, "a", object(1), Condition::None).await.expect("writes it");
                        let deleted = process.bucket_delete(&of).await;
                        assert!(matches!(deleted, Err(Error::BucketNotEmpty { .. })), "{deleted:?}");
                    }
                    "deleted" | "created" => {
                        process.bucket_delete(&of).await.expect("it is empty");
                        if case == "created" {
                            process.bucket_create(&of).await.expect("creates it");
                        }
                    }
                    _ => {}
                }
            });
            let change = BucketChange::Cors(cors("own"));
            catalog.bucket_configure(&bucket, change.clone()).await.expect("configures it");
            assert!(!lossy.is_waiting());
            let expected = match case {
                "configured" => cors("other"),
                "created" => Vec::new(),
                _ => cors("own"),
            };
            let Some(after) = get().await else {
                assert_eq!(case, "deleted");
                let result = catalog.bucket_configure(&bucket, change).await;
                assert!(matches!(result, Err(Error::NoSuchBucket { .. })), "{result:?}");
                continue;
            };
            assert_eq!(after.cors, expected, "{lost:?} {case}");
            if case != "created" {
                assert_eq!(BucketRecord { cors: Vec::new(), ..after }, before, "nothing else has changed");
            }
            let known = catalog.bucket_get(&bucket, Read::Cached).await.expect("reads it");
            assert_eq!(known.map(|known| known.cors), Some(expected), "{lost:?} {case}");
        }
    }
}

/// Without this list, nobody could tell whether a write that others have overtaken was there.
pub(crate) async fn test_an_object_knows_those_before_it(store: &impl Store) {
    let (lossy, other) = (Lossy::new(store.records().await), store.join().await);
    let catalog = RecordCatalog::new(lossy.clone());
    let bucket = new_bucket(store, &other).await;
    let get = async || {
        let found = other.object_get(&bucket, "a", Read::Fresh).await;
        found.expect("reads it").expect("it is there")
    };
    catalog.object_commit(&bucket, "a", object(1), Condition::None).await.expect("writes it");
    let first = get().await;
    assert!(first.replaced.is_empty());
    catalog.object_commit(&bucket, "a", object(2), Condition::None).await.expect("writes it");
    let second = get().await;
    assert_eq!(second.replaced, [first.id]);

    // The first try finds the second object, and the next one what has overtaken it
    let (process, of) = (other.clone(), bucket.clone());
    lossy.lose("object:", Lost::Overtaken, async move {
        process.object_commit(&of, "a", object(3), Condition::None).await.expect("writes it");
    });
    let replaced = catalog.object_commit(&bucket, "a", object(4), Condition::None).await;
    let third = replaced.expect("writes it").expect("it was there");
    assert!(!lossy.is_waiting());
    assert_eq!((third.etag.as_str(), &third.replaced), ("3", &vec![second.id, first.id]));
    let last = get().await;
    assert_eq!((last.etag.as_str(), &last.replaced), ("4", &vec![third.id, second.id, first.id]));

    // Neither tags nor copies make a new one of it
    assert!(catalog.object_tag(&bucket, "a", Headers::new()).await.expect("the store works"));
    let id = other.bucket_known(&bucket).await.expect("it is there").id;
    let owner = ChunkOwner::object(id, "a").expect("a good name");
    let (old, new) = (chunk(4).offsets, chunk(5).offsets);
    assert!(
        catalog
            .chunk_replace(&owner, &old, &new, Stopwatch::start(), MAX_WRITE_TIME)
            .await
            .expect("the store works")
    );
    let changed = get().await;
    assert_eq!((changed.id, changed.replaced), (last.id, last.replaced.clone()));

    // One from an upload is known by both ids
    let upload = start(&other, &bucket, "a", &[(1, 10)]).await;
    complete(&other, &bucket, "a", upload, &[(1, 10)]).await.expect("completes it");
    let whole = get().await;
    assert_eq!(whole.replaced[..2], [last.id, third.id]);
    catalog.object_commit(&bucket, "a", object(6), Condition::None).await.expect("writes it");
    assert_eq!(get().await.replaced[..3], [whole.id, upload, last.id]);
}
