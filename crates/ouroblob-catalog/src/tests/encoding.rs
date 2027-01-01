use ouroblob_meta::MemoryStore;
use ouroblob_meta::Records;

use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;

use super::*;
use crate::ChunkOwner;
use crate::Condition;
use crate::Headers;
use crate::MemoryCatalog;
use crate::NewObject;

const KEY: &str = "the:key";
const ID: Uuid = Uuid::from_u128(0x3031_3233_3435_3637_3839_6162_6364_6566);

fn headers(value: &str) -> BTreeMap<String, String> {
    BTreeMap::from([("k".into(), value.into())])
}

fn chunks() -> Vec<Chunk> {
    let offset = Offset { shelf: ShelfId::new(1), volume: VolumeId::new(2), position: 4 };
    vec![Chunk { length: 5, crc32c: 0x6463_6261, offsets: vec![offset] }]
}

fn object(contents: Contents) -> ObjectRecord {
    ObjectRecord {
        id: ID,
        created_ms: 6,
        size: 5,
        etag: "e".into(),
        checksum: Some("c".into()),
        headers: headers("h"),
        metadata: headers("m"),
        tags: headers("t"),
        tagged: Some(ID),
        contents,
        replaced: vec![ID],
    }
}

fn objects() -> [ObjectRecord; 2] {
    let part = PartRef { number: 3, size: 5, etag: "p".into(), checksum: Some("d".into()) };
    [Contents::Chunks(chunks()), Contents::Parts { upload: ID, parts: vec![part] }].map(object)
}

fn bucket() -> Bucket {
    let rule = CorsRule {
        id: Some("i".into()),
        origins: vec!["o".into()],
        methods: vec!["m".into()],
        headers: vec!["h".into()],
        exposed: vec!["e".into()],
        max_age: Some(9),
    };
    let expiry_rule = ExpiryRule {
        id: "i".into(),
        is_enabled: true,
        prefix: "p".into(),
        tags: headers("t"),
        larger_than: Some(1),
        smaller_than: Some(9),
        object_days: Some(2),
        upload_days: Some(3),
        has_filter: true,
    };
    let (cors, expiry) = (vec![rule], vec![expiry_rule]);
    let record = BucketRecord { id: ID, created_ms: 6, replicas: 3, cors, expiry };
    Bucket { record, deleting: true, cors_change: Some(ID), expiry_change: Some(ID) }
}

fn upload(completing: Option<Completing>) -> StartedUpload {
    let upload = NewUpload { headers: headers("h"), metadata: headers("m"), tags: headers("t") };
    StartedUpload {
        record: UploadRecord { created_ms: 6, upload },
        completing,
        aborted_ms: Some(8),
        going: Some(ID),
    }
}

fn completing() -> Option<Completing> {
    Some(Completing { over: Some(ID), since_ms: 7 })
}

fn part() -> Part {
    let part =
        NewPart { size: 5, etag: "p".into(), checksum: Some("d".into()), chunks: chunks(), started: None };
    let version = PartVersion { record: PartRecord { created_ms: 6, part }, sealed: true };
    Part { object: "object:o".into(), versions: vec![version] }
}

#[test]
fn test_the_bytes_of_the_records_do_not_change() {
    let [chunks, parts] = objects();
    let id = "\x0a\x100123456789abcdef";
    let maps = "\x2a\x06\x0a\x01k\x12\x01h\x32\x06\x0a\x01k\x12\x01m";
    let chunk = "\x08\x05\x12\x06\x08\x01\x10\x02\x18\x04\x1dabcd";
    let replaced = "\x72\x100123456789abcdef";
    // As 0.1.0 has written it
    let old = format!("{id}\x10\x06\x18\x03\x20\x01");
    let mut without = Bucket { cors_change: None, expiry_change: None, ..bucket() };
    without.record.cors.clear();
    without.record.expiry.clear();
    assert_eq!(encode_bucket(&without, &[]), old.as_bytes());
    assert_eq!(decode_bucket(KEY, old.as_bytes()).expect("a bucket"), without);
    let rule = "\x2a\x11\x0a\x01i\x12\x01o\x1a\x01m\x22\x01h\x2a\x01e\x30\x09";
    let with_cors = format!("{old}{rule}\x32\x100123456789abcdef");
    let rule = "\x3a\x1a\x0a\x01i\x10\x01\x1a\x01p\x22\x06\x0a\x01k\x12\x01t\x28\x01\x30\x09\x38\x02\x40\x03\x48\x01";
    let new = format!("{with_cors}{rule}\x42\x100123456789abcdef");
    assert_eq!(encode_bucket(&bucket(), &[]), new.as_bytes());
    let start = format!("{id}\x10\x06\x18\x05\x22\x01e{maps}");
    let part_ref = "\x42\x100123456789abcdef\x4a\x0a\x08\x03\x10\x05\x1a\x01p\x22\x01d";
    for (object, contents) in [(chunks, format!("\x3a\x0f{chunk}")), (parts, part_ref.to_owned())] {
        // As 0.1.0 has written it
        let old = format!("{start}{contents}\x52\x01c{replaced}");
        let without = ObjectRecord { tags: Headers::new(), tagged: None, ..object.clone() };
        assert_eq!(encode_object(&without, &[]), old.as_bytes());
        assert_eq!(decode_object(KEY, old.as_bytes()).expect("an object"), without);
        let tags = "\x5a\x06\x0a\x01k\x12\x01t\x62\x100123456789abcdef";
        let new = format!("{start}{contents}\x52\x01c{tags}{replaced}");
        assert_eq!(encode_object(&object, &[]), new.as_bytes());
    }
    let maps = "\x12\x06\x0a\x01k\x12\x01h\x1a\x06\x0a\x01k\x12\x01m";
    let completing_bytes = format!("\x08\x06{maps}\x22\x100123456789abcdef\x28\x07\x30\x08");
    let mut started = upload(completing());
    // 0.3.1 doesn't know this, and keeps it
    let going = "\x42\x100123456789abcdef";
    let with_tags = format!("{completing_bytes}\x3a\x06\x0a\x01k\x12\x01t");
    // They need format 2
    let bytes = [with_tags.as_bytes(), going.as_bytes(), b"\xa0\x06\x02"].concat();
    assert_eq!(encode_upload(&started, &[]), bytes);
    started.going = None;
    assert_eq!(encode_upload(&started, &[]), [with_tags.as_bytes(), b"\xa0\x06\x02"].concat());
    started.record.upload.tags.clear();
    assert_eq!(encode_upload(&started, &[]), completing_bytes.as_bytes());
    let version = format!("\x08\x06\x10\x05\x1a\x01p\x22\x0f{chunk}\x28\x01\x32\x01d");
    assert_eq!(encode_part(&part(), &[]), format!("\x0a\x08object:o\x12\x1d{version}").as_bytes());
}

#[test]
fn test_records_are_read_as_they_were_written() {
    assert_eq!(decode_bucket(KEY, &encode_bucket(&bucket(), &[])).expect("a bucket"), bucket());
    for object in objects() {
        assert_eq!(decode_object(KEY, &encode_object(&object, &[])).expect("an object"), object);
    }
    let new = Some(Completing { over: None, since_ms: 7 });
    for upload in [upload(None), upload(new), upload(completing())] {
        assert_eq!(decode_upload(KEY, &encode_upload(&upload, &[])).expect("an upload"), upload);
    }
    assert_eq!(decode_part(KEY, &encode_part(&part(), &[])).expect("a part"), part());
}

#[test]
fn test_damaged_records_are_refused() {
    let object = encode_object(&objects()[0], &[]);
    let results = [
        decode_object(KEY, &object[..object.len() - 1]).map(|_| ()),
        decode_object(KEY, b"").map(|_| ()),
        decode_bucket(KEY, b"").map(|_| ()),
        decode_upload(KEY, b"\x22\x01a").map(|_| ()),
    ];
    for result in results {
        let error = result.expect_err("it is damaged");
        assert!(error.to_string().starts_with("record the:key: "), "{error}");
    }
}

#[test]
fn test_a_part_must_say_which_object_it_is_for() {
    for object in ["", "object", "upload:o"] {
        let wrong = Part { object: object.into(), ..part() };
        let _ = decode_part(KEY, &encode_part(&wrong, &[])).expect_err("no object has that key");
    }
}

/// A field that this version doesn't know.
const UNKNOWN: &[u8] = b"\xfa\x01\x03new";

#[test]
fn test_what_a_newer_version_has_added_stays_in_all_records() {
    let [object, _] = objects();
    let check = |value: Vec<u8>, again: &dyn Fn(&[u8]) -> Vec<u8>| {
        for unknown in [&b""[..], UNKNOWN] {
            // Nothing is lost and nothing grows, and from then on the bytes stay as they are
            let old = [&value, unknown].concat();
            let new = again(&old);
            let sorted = |mut bytes: Vec<u8>| {
                bytes.sort_unstable();
                bytes
            };
            assert_eq!(sorted(new.clone()), sorted(old));
            assert!(unknown.is_empty() || new.windows(unknown.len()).any(|bytes| bytes == unknown));
            assert_eq!(again(&new), new);
        }
    };
    check(encode_bucket(&bucket(), &[]), &|old| encode_bucket(&bucket(), old));
    check(encode_object(&object, &[]), &|old| encode_object(&object, old));
    check(encode_upload(&upload(None), &[]), &|old| encode_upload(&upload(None), old));
    check(encode_part(&part(), &[]), &|old| encode_part(&part(), old));
}

/// The store of a catalog, where something newer writes, too.
async fn add(catalog: &MemoryCatalog, key: &str, field: &[u8]) {
    let found = catalog.store.record_get(key).await.expect("works").expect("it is there");
    let value = [&*found.value, field].concat();
    catalog.store.record_put(key, value, Some(found.version)).await.expect("works").expect("is the same");
}

async fn has_unknown(catalog: &MemoryCatalog, key: &str) -> bool {
    let found = catalog.store.record_get(key).await.expect("works").expect("it is there");
    found.value.windows(UNKNOWN.len()).any(|bytes| bytes == UNKNOWN)
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_whoever_changes_a_record_keeps_what_is_unknown() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    let id = catalog.bucket_create("bucket").await.expect("creates it").id;
    let bucket_key = key::bucket("bucket").expect("a good name");
    let object_key = key::object(id, "a").expect("a good name");
    let moved = |to: u64| chunks()[0].offsets.iter().map(|at| Offset { position: to, ..*at }).collect();
    add(&catalog, &bucket_key, UNKNOWN).await;

    // An object whose chunks move
    let object = NewObject { size: 5, chunks: chunks(), ..NewObject::default() };
    catalog.object_commit("bucket", "a", object, Condition::None).await.expect("writes it");
    add(&catalog, &object_key, UNKNOWN).await;
    let owner = ChunkOwner::object(id, "a").expect("a good name");
    let to: Vec<_> = moved(9);
    assert!(
        catalog
            .chunk_replace(&owner, &chunks()[0].offsets, &to, Stopwatch::start(), MAX_WRITE_TIME)
            .await
            .expect("works")
    );
    assert!(has_unknown(&catalog, &object_key).await);

    // A bucket that is almost deleted
    let error = catalog.bucket_delete("bucket").await.expect_err("it has an object");
    assert!(matches!(error, Error::BucketNotEmpty { .. }), "{error}");
    assert!(has_unknown(&catalog, &bucket_key).await);

    // An upload whose parts are sealed, and that somebody has begun to complete
    let upload = catalog.upload_create("bucket", "b", NewUpload::default()).await.expect("starts it");
    let part = NewPart { size: 5, etag: "p".into(), chunks: chunks(), ..NewPart::default() };
    let commit = async || catalog.part_commit("bucket", "b", upload, 1, part.clone()).await;
    commit().await.expect("writes it");
    let part_key = key::part(upload, 1).expect("a good number");
    add(&catalog, &part_key, UNKNOWN).await;
    commit().await.expect("writes it again");
    assert!(has_unknown(&catalog, &part_key).await);
    let parts = [(1, "p".to_owned())];
    catalog
        .upload_complete("bucket", "b", upload, &parts, "e".into(), None, Condition::None)
        .await
        .expect("completes it");
    assert!(has_unknown(&catalog, &part_key).await);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_nobody_believes_that_a_chunk_is_unused_if_its_owner_is_newer() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    let id = catalog.bucket_create("bucket").await.expect("creates it").id;
    let object = NewObject { size: 5, ..NewObject::default() };
    catalog.object_commit("bucket", "a", object, Condition::None).await.expect("writes it");
    let owner = ChunkOwner::object(id, "a").expect("a good name");
    let offset = chunks()[0].offsets[0];
    assert_eq!(catalog.chunk_find(&owner, offset).await.expect("reads it"), None);
    // It says in a new way where its data is
    add(&catalog, owner.as_str(), b"\xa0\x06\x64").await;
    let error = catalog.chunk_find(&owner, offset).await.expect_err("nobody can tell");
    assert!(error.to_string().contains("it has format 100"), "{error}");
}
