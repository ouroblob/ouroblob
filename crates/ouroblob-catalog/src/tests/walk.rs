use ouroblob_meta::MemoryStore;

use super::*;
use crate::Condition;
use crate::MemoryCatalog;
use crate::NewObject;
use crate::NewPart;
use crate::NewUpload;
use crate::ObjectRecord;
use crate::Read;
use crate::UploadRecord;
use crate::catalog::tests::chunk;
use crate::encoding::Completing;
use crate::encoding::StartedUpload;
use crate::encoding::encode_object;
use crate::encoding::encode_upload;

const BUCKET: &str = "photos";
const NAME: &str = "cat.jpg";

/// Makes a bucket with an object of two parts, and returns its upload.
async fn object_of_parts(catalog: &MemoryCatalog) -> Uuid {
    catalog.bucket_create(BUCKET).await.expect("creates it");
    let upload = catalog.upload_create(BUCKET, NAME, NewUpload::default()).await.expect("starts it");
    let mut parts = Vec::new();
    for number in [1, 7] {
        let part =
            NewPart { etag: number.to_string(), chunks: vec![chunk(number.into())], ..NewPart::default() };
        parts.push((number, part.etag.clone()));
        catalog.part_commit(BUCKET, NAME, upload, number, part).await.expect("writes it");
    }
    let etag = "all".to_owned();
    let made = catalog.upload_complete(BUCKET, NAME, upload, &parts, etag, None, Condition::None).await;
    made.expect("completes it");
    upload
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_an_object_is_dropped_only_if_all_its_parts_are_gone() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    let upload = object_of_parts(&catalog).await;
    let is_there = async || catalog.object_get(BUCKET, NAME, Read::Fresh).await.expect("works").is_some();
    let drop = async |min_age| catalog.object_drop_empty(BUCKET, NAME, min_age).await.expect("works");
    assert!(!drop(Duration::ZERO).await, "it has its parts");
    for number in [1, 7] {
        assert!(!drop(Duration::ZERO).await && is_there().await, "it has some of its parts");
        catalog.record_remove(&key::part(upload, number).expect("is fine")).await.expect("works");
    }
    assert!(!drop(Duration::from_secs(60)).await && is_there().await, "it is too young");
    assert!(drop(Duration::ZERO).await && !is_there().await);
    assert!(!drop(Duration::ZERO).await, "it is gone");
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_all_parts_are_found_also_those_that_were_replaced() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    assert_eq!(catalog.part_chunks(None, 10).await.expect("works"), []);
    let done = object_of_parts(&catalog).await;
    let open = catalog.upload_create(BUCKET, NAME, NewUpload::default()).await.expect("starts it");
    let commit = async |etag: &str, chunks| {
        let part = NewPart { etag: etag.into(), chunks, ..NewPart::default() };
        catalog.part_commit(BUCKET, NAME, open, 3, part).await.expect("writes it");
    };
    commit("a", vec![chunk(3)]).await;
    // Whoever has begun to complete it may go on, whatever is written later
    catalog.part_seal(open, 3, "a").await.expect("it is there");
    commit("b", vec![chunk(4), chunk(5)]).await;

    let mut expected = vec![
        (done, 1, vec![chunk(1)]),
        (done, 7, vec![chunk(7)]),
        (open, 3, vec![chunk(3), chunk(4), chunk(5)]),
    ];
    expected.sort_by_key(|(upload, number, _)| (*upload, *number));
    assert_eq!(catalog.part_chunks(None, 10).await.expect("works"), expected);
    let mut found: Vec<(Uuid, u32, Vec<Chunk>)> = Vec::new();
    for _ in 0..3 {
        let last = found.last().map(|(upload, number, _)| (*upload, *number));
        found.extend(catalog.part_chunks(last, 1).await.expect("works"));
    }
    assert_eq!(found, expected);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_what_a_process_left_of_a_deleted_bucket_is_never_seen_and_goes() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    object_of_parts(&catalog).await;
    let upload = catalog.upload_create(BUCKET, "b", NewUpload::default()).await.expect("starts it");
    catalog.part_commit(BUCKET, "b", upload, 1, NewPart::default()).await.expect("writes it");
    assert_eq!(catalog.bucket_clean(Duration::ZERO).await.expect("works"), 0);
    // As if all of it had been written just when the bucket was deleted
    catalog.record_remove(&key::bucket(BUCKET).expect("a good name")).await.expect("works");
    let now = object_of_parts(&catalog).await;

    let objects = async || catalog.object_list(BUCKET, "", "", "", 10).await.expect("works").objects;
    assert_eq!(objects().await.len(), 1);
    assert!(catalog.upload_list(BUCKET, "", None, 10).await.expect("works").is_empty());
    assert_eq!(catalog.bucket_clean(Duration::ZERO).await.expect("works"), 2);
    assert_eq!(objects().await.len(), 1);
    let parts = catalog.part_chunks(None, 10).await.expect("works");
    assert_eq!(parts.iter().map(|(upload, ..)| *upload).collect::<Vec<_>>(), [now; 2]);
    assert_eq!(catalog.bucket_clean(Duration::ZERO).await.expect("works"), 0);
}

/// Writes an object and an upload as another process has, under the id of a bucket that
/// isn't in the list. Then cleans up what is a day old, and returns what is left of both.
async fn left_after_clean(written_ms: u64) -> [bool; 2] {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    catalog.bucket_create(BUCKET).await.expect("creates it");
    catalog.object_commit(BUCKET, NAME, NewObject::default(), Condition::None).await.expect("writes it");
    let written = catalog.object_get(BUCKET, NAME, Read::Fresh).await.expect("works").expect("is there");
    let object = ObjectRecord { created_ms: written_ms, ..written };
    let record = UploadRecord { created_ms: written_ms, upload: NewUpload::default() };
    let upload = StartedUpload { record, completing: None, aborted_ms: None, going: None };

    let object_key = key::object(Uuid::from_u128(5), NAME).expect("a good name");
    let upload_key = key::upload(&object_key, Uuid::from_u128(6));
    let store = &catalog.store;
    store.record_put(&object_key, encode_object(&object, &[]), None).await.expect("works").expect("is new");
    store.record_put(&upload_key, encode_upload(&upload, &[]), None).await.expect("works").expect("is new");
    let deleted = catalog.bucket_clean(DAY).await.expect("works");
    let is_there = async |key: &str| store.record_get(key).await.expect("works").is_some();
    let left = [is_there(&object_key).await, is_there(&upload_key).await];
    assert_eq!(deleted, left.iter().filter(|left| !**left).count());
    assert!(catalog.object_get(BUCKET, NAME, Read::Fresh).await.expect("works").is_some());
    left
}

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const HOUR_MS: u64 = 60 * 60 * 1000;

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_what_is_young_stays_even_if_its_bucket_is_not_in_the_list() {
    assert_eq!(left_after_clean(now_ms()).await, [true; 2]);
    assert_eq!(left_after_clean(now_ms() - 23 * HOUR_MS).await, [true; 2]);
    assert_eq!(left_after_clean(now_ms() + HOUR_MS).await, [true; 2], "its clock is wrong");
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_what_is_old_goes_if_its_bucket_is_not_in_the_list() {
    assert_eq!(left_after_clean(now_ms() - 25 * HOUR_MS).await, [false; 2]);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_an_upload_whose_object_can_not_be_read_is_found_with_the_others() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    let bucket = catalog.bucket_create(BUCKET).await.expect("creates it").id;
    let object = key::object(bucket, "a").expect("a good name");
    let record = UploadRecord { created_ms: now_ms(), upload: NewUpload::default() };
    let completing = Some(Completing { over: None, since_ms: now_ms() });
    let upload = encode_upload(&StartedUpload { record, completing, aborted_ms: None, going: None }, &[]);
    let id = Uuid::from_u128(6);
    for (key, value) in [(key::upload(&object, id), upload), (object, vec![255; 9])] {
        catalog.store.record_put(&key, value, None).await.expect("works").expect("is new");
    }
    let next = catalog.upload_create(BUCKET, "b", NewUpload::default()).await.expect("starts it");
    let page = catalog.upload_walk(bucket, None, 10).await.expect("works");
    let ids: Vec<_> = page.found.iter().map(|upload| upload.id).collect();
    assert_eq!((ids, page.damaged.len()), (vec![id, next], 1));
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_buckets_that_can_not_be_read_are_left_out_and_keep_what_they_have() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    object_of_parts(&catalog).await;
    let key = key::bucket(BUCKET).expect("a good name");
    let stored = catalog.store.record_get(&key).await.expect("works").expect("it is there");
    catalog.store.record_put(&key, vec![255; 9], Some(stored.version)).await.expect("works").expect("is it");
    catalog.bucket_create("zebra").await.expect("creates it");
    let page = catalog.bucket_walk(None, 10).await.expect("works");
    let names: Vec<_> = page.found.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!((names, page.damaged.len()), (vec!["zebra"], 1));
    assert!(catalog.bucket_clean(Duration::ZERO).await.is_err());
    catalog.part_clean(Duration::ZERO).await.expect("works");
    assert_eq!(catalog.part_chunks(None, 10).await.expect("works").len(), 2);
}

/// What belongs to nothing goes all the same.
#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_record_that_can_not_be_read_does_not_keep_others_from_being_cleaned() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    object_of_parts(&catalog).await;
    // Of two buckets that are gone, and of an upload that is over
    let (bucket, upload) = (Uuid::from_u128(5), Uuid::from_u128(6));
    let old = ObjectRecord {
        created_ms: 0,
        ..catalog.object_get(BUCKET, NAME, Read::Fresh).await.expect("works").expect("it is there")
    };
    let part =
        catalog.store.record_scan(key::PARTS, &key::after(key::PARTS), 1).await.expect("works").remove(0);
    let objects = ["a", "b"].map(|name| key::object(bucket, name).expect("a good name"));
    let parts = [1, 2].map(|number| key::part(upload, number).expect("is fine"));
    for (key, value) in [
        (&objects[0], vec![255; 9]),
        (&objects[1], encode_object(&old, &[])),
        (&parts[0], vec![255; 9]),
        (&parts[1], part.value.to_vec()),
    ] {
        catalog.store.record_put(key, value, None).await.expect("works").expect("is new");
    }
    assert!(catalog.bucket_clean(Duration::ZERO).await.is_err());
    assert!(catalog.part_clean(Duration::ZERO).await.is_err());
    for (key, is_left) in objects.iter().chain(&parts).zip([true, false, true, false]) {
        let found = catalog.store.record_get(key).await.expect("works");
        assert_eq!(found.is_some(), is_left, "{key}");
    }
    assert!(catalog.object_get(BUCKET, NAME, Read::Fresh).await.expect("works").is_some());
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_walk_leaves_out_what_can_not_be_read() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    object_of_parts(&catalog).await;
    let bucket = catalog.bucket_get(BUCKET, Read::Fresh).await.expect("works").expect("it is there").id;
    let upload = catalog.upload_create(BUCKET, NAME, NewUpload::default()).await.expect("starts it");
    for number in [1, 3] {
        let part = NewPart { etag: number.to_string(), ..NewPart::default() };
        catalog.part_commit(BUCKET, NAME, upload, number, part).await.expect("writes it");
    }
    let id = Uuid::from_u128(u128::MAX);
    let object = key::object(bucket, "!").expect("a good name");
    for key in [object.clone(), key::upload(&object, id), key::part(upload, 2).expect("is fine")] {
        catalog.store.record_put(&key, vec![255; 9], None).await.expect("works").expect("is new");
    }

    let mut start = None;
    let (mut names, mut damaged) = (Vec::new(), 0);
    loop {
        let page = catalog.object_walk(bucket, start.as_deref(), 1).await.expect("works");
        names.extend(page.found.into_iter().map(|(name, _)| name));
        damaged += page.damaged.len();
        let Some(next) = page.next else { break };
        start = Some(next);
    }
    assert_eq!((names, damaged), (vec![NAME.to_owned()], 1));
    let uploads = catalog.upload_walk(bucket, None, 10).await.expect("works");
    assert_eq!((uploads.found.len(), uploads.found[0].id, uploads.damaged.len()), (1, upload, 1));
    let parts = catalog.part_walk(upload, None, 10).await.expect("works");
    let numbers: Vec<_> = parts.found.iter().map(|(number, _)| *number).collect();
    assert_eq!((numbers, parts.damaged.len()), (vec![1, 3], 1));
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_all_chunks_are_found_with_their_owners() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    let done = object_of_parts(&catalog).await;
    let bucket = catalog.bucket_ref(BUCKET, Read::Fresh).await.expect("works").expect("it is there").id;
    let mut expected = Vec::new();
    for number in 1..=5 {
        let name = format!("dogs/{number}.jpg");
        let object = NewObject { chunks: vec![chunk(number)], ..NewObject::default() };
        catalog.object_commit(BUCKET, &name, object, Condition::None).await.expect("writes it");
        expected.push((ChunkOwner::object(bucket, &name).expect("a good name"), vec![chunk(number)]));
    }
    // The one that has only parts
    expected.insert(0, (ChunkOwner::object(bucket, NAME).expect("a good name"), Vec::new()));
    for number in [1, 7] {
        let owner = ChunkOwner::part(done, number).expect("a good number");
        expected.push((owner, vec![chunk(number.into())]));
    }
    let key = key::object(bucket, "broken").expect("a good name");
    catalog.store.record_put(&key, b"\x0a\x01a".to_vec(), None).await.expect("works").expect("is new");
    for limit in [1, 3, 100] {
        let (mut found, mut damaged, mut start) = (Vec::new(), 0, None);
        loop {
            let page = catalog.chunk_walk(start.as_deref(), limit).await.expect("works");
            assert!(page.found.len() <= limit);
            found.extend(page.found);
            damaged += page.damaged.len();
            start = page.next;
            if start.is_none() {
                break;
            }
        }
        assert_eq!(damaged, 1);
        assert_eq!(found, expected, "{limit}");
    }
}
