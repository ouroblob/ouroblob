//! What every implementation must do. `catalog_tests!` runs all of it on one.

use std::time::Instant;

use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use super::*;
use crate::Chunk;
use crate::Contents;
use crate::Headers;
use crate::RecordCatalog;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;

/// A store that processes can join.
pub(crate) trait Store {
    type Records: Meta + Records + Clone + 'static;

    /// Starts a process.
    async fn records(&self) -> Self::Records;

    /// Starts a process with a catalog.
    async fn join(&self) -> RecordCatalog<Self::Records> {
        RecordCatalog::new(self.records().await)
    }

    /// Returns whether there is a record with this key.
    async fn has_record(&self, key: &str) -> bool;

    /// Deletes a record, whatever it means to the others.
    async fn remove_record(&self, key: &str);

    /// Returns a number that no other test on the store uses.
    fn unique(&self) -> u64;
}

macro_rules! catalog_tests {
    ($store:expr, $(#[$attr:meta])+) => {
        crate::catalog::tests::catalog_tests! { @each catalog, $store, { $(#[$attr])+ },
            test_a_bucket_is_there_from_its_creation_to_its_deletion
            test_a_bucket_with_anything_in_it_is_not_deleted
            test_nothing_is_written_without_a_bucket
            test_an_object_is_there_until_it_is_replaced_or_deleted
            test_an_object_is_written_only_if_the_condition_is_met
            test_one_of_many_that_race_to_create_an_object_does
            test_only_one_of_many_changes_finds_the_same_etag
            test_no_change_is_lost_when_all_match_the_etag
            test_a_fresh_read_sees_what_others_have_written_before
            test_a_bucket_deleted_during_a_commit_takes_no_object_along
        }
        crate::catalog::tests::catalog_tests! { @each archive, $store, { $(#[$attr])+ },
            test_an_archive_is_registered_once
            test_an_archive_changes_only_over_what_was_read
            test_the_volumes_of_an_archive_are_noted
        }
        crate::catalog::tests::catalog_tests! { @each record_groups, $store, { $(#[$attr])+ },
            test_a_group_is_found_by_each_of_its_volumes
            test_all_groups_are_listed
        }
        crate::catalog::tests::catalog_tests! { @each list, $store, { $(#[$attr])+ },
            test_lists_are_like_those_of_a_simple_model
            test_a_list_has_the_objects_of_its_bucket_only
        }
        crate::catalog::tests::catalog_tests! { @each upload, $store, { $(#[$attr])+ },
            test_an_object_is_made_from_the_parts_of_an_upload
            test_an_upload_is_completed_only_with_the_right_parts
            test_the_parts_go_with_the_upload_or_the_object
            test_uploads_are_listed_until_they_end
            test_an_object_has_all_its_parts_whatever_happens_at_once
        }
        crate::catalog::tests::catalog_tests! { @each record_catalog, $store, { $(#[$attr])+ },
            test_a_commit_whose_answer_is_lost_has_worked
            test_a_commit_never_comes_back_over_a_later_one
            test_a_change_that_is_overtaken_is_done_after_that
            test_nobody_is_told_what_nobody_can_know
            test_a_commit_does_not_bring_back_what_was_deleted
            test_an_object_from_an_upload_never_comes_back_either
            test_a_part_never_comes_back_over_a_later_one
            test_of_two_parts_that_one_counts_which_was_sent_last
            test_a_new_bucket_is_written_into_by_those_who_remember_the_old_one
            test_a_part_is_found_also_if_it_is_remembered_from_before_the_object
            test_tags_change_without_the_object_and_never_come_back
            test_a_write_sees_an_object_whose_tags_change_as_the_same
            test_a_bucket_is_configured_and_never_as_before
            test_an_object_knows_those_before_it
        }
        crate::catalog::tests::catalog_tests! { @each chunk, $store, { $(#[$attr])+ },
            test_a_chunk_is_used_while_its_owner_lists_it
            test_the_copies_of_a_part_can_move
            test_a_record_with_a_place_in_an_archive_has_its_format
            test_only_old_parts_that_nobody_has_are_cleaned_up
        }
    };
    (@each $module:ident, $store:expr, $attrs:tt, $($name:ident)+) => {
        $(crate::catalog::tests::catalog_tests! { @one $module, $store, $attrs, $name })+
    };
    (@one $module:ident, $store:expr, { $(#[$attr:meta])+ }, $name:ident) => {
        $(#[$attr])+
        async fn $name() {
            crate::$module::tests::$name(&$store).await;
        }
    };
}
pub(crate) use catalog_tests;

/// Waits until something is so that another process has changed.
pub(crate) async fn soon(mut done: impl AsyncFnMut() -> bool) {
    let started = Instant::now();
    while !done().await {
        assert!(started.elapsed() < Duration::from_secs(5), "it takes too long");
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Creates a bucket that no other test uses.
pub(crate) async fn new_bucket(store: &impl Store, catalog: &impl Catalog) -> String {
    let bucket = format!("test-{}", store.unique());
    catalog.bucket_create(&bucket).await.expect("creates it");
    bucket
}

pub(crate) fn chunk(number: u64) -> Chunk {
    let offset = |shelf| Offset { shelf: ShelfId::new(shelf), volume: VolumeId::new(number), position: 4 };
    Chunk { length: 5, crc32c: 0x6463_6261, offsets: vec![offset(1), offset(2)] }
}

/// Returns an object whose etag and data have this number.
pub(crate) fn object(number: u64) -> NewObject {
    let headers = Headers::from([("content-type".into(), "text/plain".into())]);
    let metadata = Headers::from([("number".into(), number.to_string())]);
    let tags = Headers::from([("tag".into(), number.to_string())]);
    NewObject {
        size: 5,
        etag: number.to_string(),
        checksum: Some("c".into()),
        headers,
        metadata,
        tags,
        chunks: vec![chunk(number)],
        started: None,
        owner: None,
    }
}

pub(crate) fn etag(object: Option<ObjectRecord>) -> Option<String> {
    object.map(|object| object.etag)
}

pub(crate) async fn etag_of(catalog: &impl Catalog, bucket: &str, name: &str, read: Read) -> Option<String> {
    etag(catalog.object_get(bucket, name, read).await.expect("reads it"))
}

fn assert_no_bucket<T: std::fmt::Debug>(result: Result<T, Error>) {
    assert!(matches!(result, Err(Error::NoSuchBucket { .. })), "{result:?}");
}

pub(crate) async fn test_a_bucket_is_there_from_its_creation_to_its_deletion(store: &impl Store) {
    let (first, second) = (store.join().await, store.join().await);
    let name = format!("test-{}", store.unique());
    let list = async || {
        let buckets = first.bucket_list().await.expect("lists them");
        assert!(buckets.is_sorted_by(|(a, _), (b, _)| a < b));
        buckets.into_iter().find(|(found, _)| *found == name).map(|(_, bucket)| bucket)
    };
    assert_eq!(list().await, None);
    assert_no_bucket(first.bucket_delete(&name).await);
    let bucket = first.bucket_create(&name).await.expect("creates it");
    assert_eq!(bucket.replicas, 3);
    assert_ne!(bucket.created_ms, 0);
    let result = second.bucket_create(&name).await;
    assert!(matches!(result, Err(Error::BucketExists { .. })), "{result:?}");
    assert_eq!(second.bucket_get(&name, Read::Fresh).await.expect("reads it").as_ref(), Some(&bucket));
    assert_eq!(list().await.as_ref(), Some(&bucket));

    second.bucket_delete(&name).await.expect("it is empty");
    assert_eq!(first.bucket_get(&name, Read::Fresh).await.expect("reads it"), None);
    assert_eq!(second.bucket_get(&name, Read::Cached).await.expect("reads it"), None);
    assert_eq!(list().await, None);
    let again = first.bucket_create(&name).await.expect("creates it");
    assert_ne!(again.id, bucket.id);
}

pub(crate) async fn test_a_bucket_with_anything_in_it_is_not_deleted(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let refused = async || {
        let result = catalog.bucket_delete(&bucket).await;
        assert!(matches!(result, Err(Error::BucketNotEmpty { .. })), "{result:?}");
    };
    catalog.object_commit(&bucket, "a/b", object(1), Condition::None).await.expect("writes it");
    refused().await;
    catalog.object_commit(&bucket, "c", object(2), Condition::None).await.expect("it can still be used");
    for name in ["a/b", "c"] {
        refused().await;
        catalog.object_delete(&bucket, name, None).await.expect("deletes it");
    }
    let upload = catalog.upload_create(&bucket, "a", NewUpload::default()).await.expect("starts it");
    refused().await;
    catalog.upload_abort(&bucket, "a", upload).await.expect("aborts it");
    catalog.bucket_delete(&bucket).await.expect("it is empty");
}

pub(crate) async fn test_nothing_is_written_without_a_bucket(store: &impl Store) {
    let (catalog, other) = (store.join().await, store.join().await);
    let bucket = new_bucket(store, &catalog).await;
    // It may still remember the bucket
    assert!(other.bucket_get(&bucket, Read::Cached).await.expect("reads it").is_some());
    catalog.bucket_delete(&bucket).await.expect("it is empty");
    for catalog in [&catalog, &other] {
        assert_no_bucket(catalog.object_commit(&bucket, "a", object(1), Condition::None).await);
        assert_no_bucket(catalog.upload_create(&bucket, "a", NewUpload::default()).await);
    }
    assert_eq!(catalog.object_get(&bucket, "a", Read::Fresh).await.expect("reads it"), None);
    assert!(catalog.upload_list(&bucket, "", None, 10).await.expect("lists them").is_empty());
}

pub(crate) async fn test_an_object_is_there_until_it_is_replaced_or_deleted(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let get = async |name| catalog.object_get(&bucket, name, Read::Cached).await.expect("reads it");
    assert_eq!(get("a/b.c").await, None);
    let mut before = None;
    for number in [1, 2] {
        let new = object(number);
        let replaced = catalog.object_commit(&bucket, "a/b.c", new.clone(), Condition::None).await;
        assert_eq!(replaced.expect("writes it"), before);
        let found = get("a/b.c").await.expect("it is there");
        assert_ne!(found.created_ms, 0);
        assert_eq!((found.size, &found.etag, &found.checksum), (new.size, &new.etag, &new.checksum));
        assert_eq!((&found.headers, &found.metadata, &found.tags), (&new.headers, &new.metadata, &new.tags));
        assert_eq!(found.contents, Contents::Chunks(new.chunks));
        before = Some(found);
    }
    assert_eq!(get("a.b/c").await, None);
    assert_eq!(catalog.object_delete(&bucket, "a/b.c", None).await.expect("deletes it"), before);
    assert_eq!(get("a/b.c").await, None);
    assert_eq!(catalog.object_delete(&bucket, "a/b.c", None).await.expect("nothing to do"), None);
}

pub(crate) async fn test_an_object_is_written_only_if_the_condition_is_met(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let commit = async |number, condition| match catalog
        .object_commit(&bucket, "a", object(number), condition)
        .await
    {
        Ok(replaced) => Ok(etag(replaced)),
        Err(Error::ConditionFailed { found }) => Err(found),
        Err(error) => panic!("another error: {error}"),
    };
    let text = |text: &str| Some(text.to_owned());
    assert_eq!(commit(1, Condition::IfMatch("1")).await, Err(None));
    assert_eq!(commit(1, Condition::IfNotExists).await, Ok(None));
    assert_eq!(commit(2, Condition::IfNotExists).await, Err(text("1")));
    assert_eq!(commit(2, Condition::IfMatch("2")).await, Err(text("1")));
    assert_eq!(commit(2, Condition::IfMatch("1")).await, Ok(text("1")));
    assert_eq!(etag(catalog.object_get(&bucket, "a", Read::Fresh).await.expect("reads it")), text("2"));
}

/// Runs a task for each number on one of two processes, and returns what they return.
pub(crate) async fn race<C: Catalog + Clone + 'static, T: 'static>(
    catalogs: &[C; 2],
    count: u64,
    task: impl AsyncFn(C, u64) -> T + Clone + 'static,
) -> Vec<T> {
    let start = |number: u64| {
        let (catalog, task) = (catalogs[usize::from(number % 2 == 1)].clone(), task.clone());
        compio::runtime::spawn(async move { task(catalog, number).await })
    };
    let mut results = Vec::new();
    for task in (1..=count).map(start).collect::<Vec<_>>() {
        results.push(task.await.expect("no panic"));
    }
    results
}

pub(crate) async fn test_one_of_many_that_race_to_create_an_object_does(store: &impl Store) {
    let catalogs = [store.join().await, store.join().await];
    let bucket = new_bucket(store, &catalogs[0]).await;
    for name in ["a", "b", "c"] {
        let of = bucket.clone();
        let created = race(&catalogs, 8, async move |catalog, number| {
            match catalog.object_commit(&of, name, object(number), Condition::IfNotExists).await {
                Ok(replaced) => {
                    assert_eq!(replaced, None);
                    Some(number.to_string())
                }
                Err(Error::ConditionFailed { .. } | Error::Conflict) => None,
                Err(error) => panic!("another error: {error}"),
            }
        });
        let created: Vec<_> = created.await.into_iter().flatten().collect();
        assert_eq!(created.len(), 1);
        let found = catalogs[0].object_get(&bucket, name, Read::Fresh).await.expect("reads it");
        assert_eq!(etag(found), Some(created[0].clone()));
    }
}

pub(crate) async fn test_only_one_of_many_changes_finds_the_same_etag(store: &impl Store) {
    let catalogs = [store.join().await, store.join().await];
    let bucket = new_bucket(store, &catalogs[0]).await;
    for name in ["a", "b", "c"] {
        catalogs[0].object_commit(&bucket, name, object(0), Condition::None).await.expect("writes it");
        let of = bucket.clone();
        let changed = race(&catalogs, 8, async move |catalog, number| {
            let changed = if number % 4 < 2 {
                catalog.object_delete(&of, name, Some("0")).await.map(|_| None)
            } else {
                let commit = catalog.object_commit(&of, name, object(number), Condition::IfMatch("0"));
                commit.await.map(|_| Some(number.to_string()))
            };
            match changed {
                Ok(left) => Some(left),
                Err(Error::ConditionFailed { .. } | Error::Conflict) => None,
                Err(error) => panic!("another error: {error}"),
            }
        });
        let left: Vec<_> = changed.await.into_iter().flatten().collect();
        assert_eq!(left.len(), 1, "{left:?}");
        let found = catalogs[0].object_get(&bucket, name, Read::Fresh).await.expect("reads it");
        assert_eq!(etag(found), left[0]);
    }
}

pub(crate) async fn test_no_change_is_lost_when_all_match_the_etag(store: &impl Store) {
    const TASKS: u64 = 6;
    const TIMES: u64 = 5;
    let catalogs = [store.join().await, store.join().await];
    let bucket = new_bucket(store, &catalogs[0]).await;
    catalogs[0].object_commit(&bucket, "a", object(0), Condition::None).await.expect("writes it");
    let of = bucket.clone();
    race(&catalogs, TASKS, async move |catalog, _| {
        let mut done = 0;
        while done < TIMES {
            let found = catalog.object_get(&of, "a", Read::Fresh).await.expect("reads it");
            let last = found.expect("it is there").etag;
            let next = object(last.parse::<u64>().expect("a number") + 1);
            match catalog.object_commit(&of, "a", next, Condition::IfMatch(&last)).await {
                Ok(replaced) => {
                    assert_eq!(etag(replaced), Some(last));
                    done += 1;
                }
                Err(Error::ConditionFailed { .. } | Error::Conflict) => {}
                Err(error) => panic!("another error: {error}"),
            }
        }
    })
    .await;
    let found = catalogs[0].object_get(&bucket, "a", Read::Fresh).await.expect("reads it");
    assert_eq!(etag(found), Some((TASKS * TIMES).to_string()));
}

pub(crate) async fn test_a_fresh_read_sees_what_others_have_written_before(store: &impl Store) {
    let (writer, reader) = (store.join().await, store.join().await);
    let bucket = new_bucket(store, &writer).await;
    for number in 0..20 {
        let written = Some(number.to_string());
        writer.object_commit(&bucket, "a", object(number), Condition::None).await.expect("writes it");
        let read = async |catalog: &_, how| etag_of(catalog, &bucket, "a", how).await;
        assert_eq!(read(&writer, Read::Cached).await, written, "it is its own");
        assert_eq!(read(&reader, Read::Fresh).await, written);
        soon(async || read(&reader, Read::Cached).await == written).await;
    }
}

pub(crate) async fn test_a_bucket_deleted_during_a_commit_takes_no_object_along(store: &impl Store) {
    let catalogs = [store.join().await, store.join().await];
    for round in 0..20 {
        let bucket = new_bucket(store, &catalogs[0]).await;
        let of = bucket.clone();
        let done = race(&catalogs, 4, async move |catalog, number| {
            let result = if number == 4 {
                catalog.bucket_delete(&of).await
            } else {
                if number > 1 && round % 2 == 0 {
                    compio::time::sleep(Duration::from_micros(200 * number * round)).await;
                }
                catalog.object_commit(&of, "a", object(number), Condition::None).await.map(|_| ())
            };
            match result {
                Ok(()) => true,
                Err(Error::BucketNotEmpty { .. } | Error::NoSuchBucket { .. } | Error::Busy) => false,
                Err(error) => panic!("another error: {error}"),
            }
        });
        let done = done.await;
        let is_there = catalogs[0].bucket_get(&bucket, Read::Fresh).await.expect("reads it").is_some();
        let object = catalogs[0].object_get(&bucket, "a", Read::Fresh).await.expect("reads it");
        assert_eq!(is_there, !done[3]);
        assert_eq!(object.is_some(), is_there, "{done:?}");
        assert_eq!(done[..3].contains(&true), is_there, "{done:?}");
    }
}
