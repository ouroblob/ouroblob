//! What every implementation must do with chunks, and with parts that nobody has
//! any more. `catalog_tests!` runs all of it on one.

use std::time::Duration;

use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;

use super::*;
use crate::ARCHIVE_FORMAT;
use crate::Archives;
use crate::Catalog;
use crate::Condition;
use crate::Read;
use crate::catalog::tests::Store;
use crate::catalog::tests::chunk;
use crate::catalog::tests::new_bucket;
use crate::catalog::tests::object;
use crate::catalog::tests::soon;
use crate::upload::tests::complete;
use crate::upload::tests::read;
use crate::upload::tests::start;

/// Longer than any commit of the tests that run at the same time.
const MIN_AGE: Duration = Duration::from_secs(3);

pub(crate) async fn test_a_chunk_is_used_while_its_owner_lists_it(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let id = catalog.bucket_get(&bucket, Read::Fresh).await.expect("reads it").expect("it is there").id;
    let owner = ChunkOwner::object(id, "a/b").expect("good names");
    let used = async |data| {
        let offsets = chunk(data).offsets;
        let first = catalog.chunk_is_used(&owner, offsets[0]).await.expect("looks");
        assert_eq!(catalog.chunk_is_used(&owner, offsets[1]).await.expect("looks"), first);
        first
    };
    assert!(!used(1).await);
    catalog.object_commit(&bucket, "a/b", object(1), Condition::None).await.expect("writes it");
    assert_eq!([used(1).await, used(2).await], [true, false]);
    catalog.object_commit(&bucket, "a/b", object(2), Condition::None).await.expect("writes it");
    assert_eq!([used(1).await, used(2).await], [false, true]);

    let (old, new) = (chunk(2).offsets, chunk(3).offsets);
    let replace = async |old: &[Offset], new: &[Offset]| {
        catalog
            .chunk_replace(&owner, old, new, Stopwatch::start(), MAX_WRITE_TIME)
            .await
            .expect("the store works")
    };
    assert!(!replace(&chunk(1).offsets, &new).await, "it doesn't have it");
    assert!(!replace(&old[..1], &new).await, "it has one more");
    assert!(replace(&old, &new).await);
    assert!(replace(&old, &new).await, "it is done already");
    assert_eq!([used(2).await, used(3).await], [false, true]);
    assert_eq!(read(&catalog, &bucket, "a/b").await, Some(vec![chunk(3)]));
    // Whoever has looked at the object before that can still replace it
    let replaced = catalog.object_commit(&bucket, "a/b", object(4), Condition::IfMatch("2")).await;
    assert!(replaced.expect("writes it").is_some());
    assert!(!replace(&new, &old).await, "it is another object");
}

pub(crate) async fn test_the_copies_of_a_part_can_move(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let upload = start(&catalog, &bucket, "a", &[(1, 10)]).await;
    let owner = ChunkOwner::part(upload, 1).expect("a good number");
    let replace = async |old, new| {
        catalog
            .chunk_replace(
                &owner,
                &chunk(old).offsets,
                &chunk(new).offsets,
                Stopwatch::start(),
                MAX_WRITE_TIME,
            )
            .await
            .expect("works")
    };
    assert!(replace(10, 11).await);
    complete(&catalog, &bucket, "a", upload, &[(1, 10)]).await.expect("completes it");
    assert_eq!(read(&catalog, &bucket, "a").await, Some(vec![chunk(11)]));
    assert!(replace(11, 12).await);
    assert_eq!(read(&catalog, &bucket, "a").await, Some(vec![chunk(12)]));
    catalog.object_delete(&bucket, "a", None).await.expect("deletes it");
    assert!(!replace(12, 13).await);
}

pub(crate) async fn test_only_old_parts_that_nobody_has_are_cleaned_up(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let made = start(&catalog, &bucket, "a", &[(1, 10)]).await;
    complete(&catalog, &bucket, "a", made, &[(1, 10)]).await.expect("completes it");
    let started = start(&catalog, &bucket, "b", &[(1, 20)]).await;
    // As if its process had stopped before it deleted them
    let left = start(&catalog, &bucket, "c", &[(1, 30), (2, 40)]).await;
    let (_, object) = catalog.upload_object(&bucket, "c", left).await.expect("the bucket is there");
    let key = key::upload(&object, left);
    store.remove_record(&key).await;
    let owner = ChunkOwner::part(left, 1).expect("a good number");
    let is_there = async || store.has_record(owner.as_str()).await;
    assert!(!catalog.chunk_is_used(&owner, chunk(30).offsets[0]).await.expect("looks"));

    catalog.part_clean(Duration::from_secs(3600)).await.expect("the store works");
    assert!(is_there().await, "it is too new");
    compio::time::sleep(MIN_AGE).await;
    // The clock of the machine may be set back a little meanwhile
    let mut count = 0;
    soon(async || {
        count += catalog.part_clean(MIN_AGE).await.expect("the store works");
        count >= 2
    })
    .await;
    assert!(!is_there().await);
    assert_eq!(read(&catalog, &bucket, "a").await, Some(vec![chunk(10)]));
    let parts = catalog.part_list(&bucket, "b", started, 0, 10).await.expect("lists them");
    assert_eq!(parts.len(), 1);
}

pub(crate) async fn test_a_record_with_a_place_in_an_archive_has_its_format(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let id = catalog.bucket_get(&bucket, Read::Fresh).await.expect("reads it").expect("it is there").id;
    catalog.object_commit(&bucket, "a", object(1), Condition::None).await.expect("writes it");
    let upload = start(&catalog, &bucket, "b", &[(1, 10)]).await;
    let owners =
        [ChunkOwner::object(id, "a").expect("a name"), ChunkOwner::part(upload, 1).expect("a number")];
    for (owner, data) in owners.into_iter().zip([1, 10]) {
        // The field with the format, which all versions know
        let is_marked = async || {
            let stored = store.records().await.record_get(owner.as_str()).await.expect("reads it");
            stored
                .expect("it is there")
                .value
                .windows(3)
                .any(|bytes| bytes == [0xa0, 0x06, ARCHIVE_FORMAT as u8])
        };
        assert!(!is_marked().await);
        let (old, place) = (chunk(data).offsets, chunk(20).offsets[0]);
        assert!(
            !catalog
                .chunk_archive(&owner, &old[..1], place, Stopwatch::start(), MAX_WRITE_TIME)
                .await
                .expect("works"),
            "it has one more"
        );
        for _ in 0..2 {
            assert!(
                catalog
                    .chunk_archive(&owner, &old, place, Stopwatch::start(), MAX_WRITE_TIME)
                    .await
                    .expect("works")
            );
        }
        let found = catalog.chunk_find(&owner, place).await.expect("works").expect("it lists it");
        assert_eq!(found.offsets, [place]);
        assert!(is_marked().await);
        // It stays, as nobody looks where the others are
        assert!(
            catalog
                .chunk_replace(&owner, &[place], &old, Stopwatch::start(), MAX_WRITE_TIME)
                .await
                .expect("works")
        );
        assert!(is_marked().await);
    }
}
