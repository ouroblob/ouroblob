use super::*;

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
        contents,
    }
}

fn objects() -> [ObjectRecord; 2] {
    let part = PartRef { number: 3, size: 5, etag: "p".into(), checksum: Some("d".into()) };
    [Contents::Chunks(chunks()), Contents::Parts { upload: ID, parts: vec![part] }].map(object)
}

fn bucket() -> Bucket {
    Bucket { record: BucketRecord { id: ID, created_ms: 6, replicas: 3 }, deleting: true }
}

fn upload(completing: Option<Completing>) -> StartedUpload {
    let upload = NewUpload { headers: headers("h"), metadata: headers("m") };
    StartedUpload { record: UploadRecord { created_ms: 6, upload }, completing, aborted_ms: Some(8) }
}

fn completing() -> Option<Completing> {
    Some(Completing { over: Some(ID), since_ms: 7 })
}

fn part() -> Part {
    let part = NewPart { size: 5, etag: "p".into(), checksum: Some("d".into()), chunks: chunks() };
    let version = PartVersion { record: PartRecord { created_ms: 6, part }, sealed: true };
    Part { object: "object:o".into(), versions: vec![version] }
}

#[test]
fn test_the_bytes_of_the_records_do_not_change() {
    let [chunks, parts] = objects();
    let id = "\x0a\x100123456789abcdef";
    let maps = "\x2a\x06\x0a\x01k\x12\x01h\x32\x06\x0a\x01k\x12\x01m";
    let chunk = "\x08\x05\x12\x06\x08\x01\x10\x02\x18\x04\x1dabcd";
    assert_eq!(encode_bucket(&bucket(), &[]), format!("{id}\x10\x06\x18\x03\x20\x01").as_bytes());
    let start = format!("{id}\x10\x06\x18\x05\x22\x01e{maps}");
    assert_eq!(encode_object(&chunks, &[]), format!("{start}\x3a\x0f{chunk}\x52\x01c").as_bytes());
    let part_ref = "\x42\x100123456789abcdef\x4a\x0a\x08\x03\x10\x05\x1a\x01p\x22\x01d";
    assert_eq!(encode_object(&parts, &[]), format!("{start}{part_ref}\x52\x01c").as_bytes());
    let maps = "\x12\x06\x0a\x01k\x12\x01h\x1a\x06\x0a\x01k\x12\x01m";
    let completing_bytes = format!("\x08\x06{maps}\x22\x100123456789abcdef\x28\x07\x30\x08");
    assert_eq!(encode_upload(&upload(completing()), &[]), completing_bytes.as_bytes());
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
