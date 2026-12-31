//! Records in the store that hold anything, and all that reads them.

use std::time::Duration;

use ouroblob_meta::MemoryStore;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_test_random::Random;
use ouroblob_test_random::run;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::*;

/// What reading all records may allocate, which is much more than they have.
const MOST_BYTES: usize = 4 << 20;
const BUCKET: &str = "bucket";
const WORDS: [&str; 6] = [":", "/", ".", ".\u{1}", ".\u{2}", "00001"];

/// Calls everything that reads records. Whatever they hold, it only has to come back.
async fn read_all(catalog: &MemoryCatalog, bucket: Uuid, upload: Uuid, offset: Offset) {
    for read in [Read::Fresh, Read::Cached] {
        let _ = catalog.bucket_get(BUCKET, read).await;
        let _ = catalog.group_find(offset.shelf, offset.volume, read).await;
        let part = PartRef { number: 1, size: 5, etag: "part".into(), checksum: None };
        let _ = catalog.part_get(upload, &part, read).await;
        for name in ["a.b/c", "parts"] {
            let _ = catalog.object_get(BUCKET, name, read).await;
        }
    }
    let _ = catalog.bucket_list().await;
    for delimiter in ["", "/"] {
        let _ = catalog.object_list(BUCKET, "", delimiter, "", 10).await;
    }
    let _ = catalog.upload_get(BUCKET, "going", upload).await;
    let _ = catalog.upload_list(BUCKET, "", Some(("a", Some(upload))), 10).await;
    let _ = catalog.upload_parts(BUCKET, "going", upload, &[(1, "part".into())]).await;
    let _ = catalog.part_list(BUCKET, "going", upload, 0, 10).await;
    let _ = catalog.object_walk(bucket, None, 10).await;
    let _ = catalog.upload_walk(bucket, None, 10).await;
    let _ = catalog.part_walk(upload, None, 10).await;
    let _ = catalog.part_chunks(None, 10).await;
    let _ = catalog.group_list().await;
    let owners = [ChunkOwner::object(bucket, "a.b/c"), ChunkOwner::part(upload, 1)];
    for owner in owners.into_iter().map(|owner| owner.expect("it is allowed")) {
        let _ = catalog.chunk_find(&owner, offset).await;
    }
}

#[compio::test]
async fn test_no_record_stops_who_reads_it() {
    let store = MemoryStore::new().connect();
    let catalog = MemoryCatalog::new(store.clone());
    let bucket = catalog.bucket_create(BUCKET).await.expect("creates it").id;
    let offset = Offset { shelf: ShelfId::new(1), volume: VolumeId::new(2), position: 4096 };
    let chunks = vec![Chunk { length: 5, crc32c: 6, offsets: vec![offset; 3] }];
    let headers = Headers::from([("content-type".to_owned(), "text/plain".to_owned())]);
    let object = NewObject {
        size: 5,
        etag: "etag".into(),
        checksum: Some("CRC32:NhCmhg==".into()),
        headers: headers.clone(),
        metadata: headers.clone(),
        tags: headers.clone(),
        chunks: chunks.clone(),
        owner: None,
        started: None,
    };
    catalog.object_commit(BUCKET, "a.b/c", object, Condition::None).await.expect("writes it");
    let mut last = Uuid::nil();
    for name in ["parts", "going"] {
        let new = NewUpload { headers: headers.clone(), metadata: headers.clone(), tags: headers.clone() };
        last = catalog.upload_create(BUCKET, name, new).await.expect("starts it");
        let part =
            NewPart { size: 5, etag: "part".into(), checksum: None, chunks: chunks.clone(), started: None };
        catalog.part_commit(BUCKET, name, last, 1, part).await.expect("writes it");
        if name == "parts" {
            let parts = [(1, "part".to_owned())];
            let complete = catalog
                .upload_complete(BUCKET, name, last, &parts, "all".into(), None, Condition::None)
                .await;
            complete.expect("completes it");
        }
    }
    let volume = GroupVolume { shelf: ShelfId::new(1), volume: VolumeId::new(2), length: 9000 };
    let group = GroupRecord {
        id: Uuid::from_u128(7),
        created_ms: 6,
        data: vec![volume],
        parity: vec![GroupVolume { shelf: ShelfId::new(2), ..volume }],
    };
    catalog.group_create(&group).await.expect("creates it");
    let rule = CorsRule { origins: vec!["*".into()], max_age: Some(5), ..CorsRule::default() };
    let old = ExpiryRule { tags: headers, object_days: Some(1), ..ExpiryRule::default() };
    for change in [BucketChange::Cors(vec![rule]), BucketChange::Expiry(vec![old])] {
        catalog.bucket_configure(BUCKET, change).await.expect("configures it");
    }
    let mut records = store.record_scan("", "\u{10ffff}", usize::MAX).await.expect("lists them");
    // Their ids are others in each run, but a seed should damage the same one
    records.sort_by_key(|record| (record.key.split(':').next().map(str::to_owned), record.value.len()));

    run(MOST_BYTES, async |random: &mut Random| {
        let StoredRecord { key, value, .. } = &records[random.below(records.len())];
        let (mut new_key, mut new_value) = (key.clone(), value.to_vec());
        if random.once_in(4) {
            new_key = random.damage_text(key, &WORDS);
        }
        random.damage(&mut new_value);
        if let Ok(owner) = new_key.parse::<ChunkOwner>() {
            assert_eq!(owner.as_str(), new_key);
        }
        let expected = store.record_get(&new_key).await.expect("reads it").map(|found| found.version);
        let put = store.record_put(&new_key, new_value, expected).await.expect("writes it");
        assert!(put.is_some());
        read_all(&catalog, bucket, last, offset).await;
        let _ = catalog.object_drop_empty(BUCKET, "parts", Duration::from_secs(1)).await;
        catalog.record_remove(&new_key).await.expect("deletes it");
        for StoredRecord { key, value, .. } in &records {
            if store.record_get(key).await.expect("reads it").is_none() {
                store.record_put(key, value.to_vec(), None).await.expect("writes it");
            }
        }
    })
    .await;
}

fn random_extents(random: &mut Random) -> Vec<Extent> {
    let mut extent = |_| {
        let offset = |random: &mut Random| Offset {
            shelf: ShelfId::new(random.number()),
            volume: VolumeId::new(random.number()),
            position: random.number(),
        };
        let offsets = (0..random.below(4)).map(|_| offset(random)).collect();
        let chunk = Chunk { length: random.number(), crc32c: random.number() as u32, offsets };
        if random.once_in(2) {
            chunk.into()
        } else {
            Extent { chunk, start: random.number(), size: random.number() }
        }
    };
    (0..3).map(&mut extent).collect()
}

fn random_text(random: &mut Random) -> Option<String> {
    if random.once_in(3) { None } else { Some(random.text(12)) }
}

/// Makes a record that nobody would write: its numbers can be anything.
fn random_value(random: &mut Random) -> ValueRecord {
    let pieces = (0..random.below(4)).map(|_| {
        // One with a record of its own lists no places, and may say any size
        let extents = if random.once_in(2) { Vec::new() } else { random_extents(random) };
        let sum = extents.iter().fold(0_u64, |sum, extent| sum.wrapping_add(extent.size));
        let size = if extents.is_empty() || random.once_in(8) { random.number() } else { sum };
        Piece { id: Uuid::from_u128(random.number().into()), size, extents }
    });
    let pieces = pieces.collect();
    ValueRecord {
        attributes: (0..random.below(3)).map(|_| (random.text(8), random.text(8))).collect(),
        pieces,
        indexes: (0..random.below(3)).map(|_| (random.text(8), random.text(8))).collect(),
        partition: random_text(random),
        write: Uuid::from_u128(random.number().into()),
        replaced: (0..random.below(9)).map(|_| Uuid::from_u128(random.number().into())).collect(),
    }
}

/// What can be read of a value or a piece makes sense in itself, and is read as the same again.
#[compio::test]
async fn test_no_value_or_piece_stops_who_reads_it() {
    let store = MemoryStore::new().connect();
    let catalog = MemoryCatalog::new(store.clone());
    let object = ObjectRecord {
        id: Uuid::from_u128(5),
        created_ms: 1,
        size: 10,
        etag: "etag".into(),
        checksum: None,
        headers: Headers::default(),
        metadata: Headers::default(),
        tags: Headers::default(),
        contents: Contents::Chunks(Vec::new()),
        replaced: Default::default(),
        tagged: Default::default(),
    };
    let foreign = [
        encoding::encode_object(&object, &[]),
        ValueRecord::default().encode(&[]),
        PieceRecord::default().encode(&[]),
        b"text".to_vec(),
    ];
    run(MOST_BYTES, async |random: &mut Random| {
        let value = random_value(random);
        let holder = |random: &mut Random| Holder {
            namespace: Uuid::from_u128(random.number().into()),
            partition: random_text(random),
            key: random.text(12),
            is_numbered: random.once_in(2),
        };
        let holders = (0..random.below(3)).map(|_| holder(random)).collect();
        let piece = PieceRecord { extents: random_extents(random), holders };
        let mut stored = match random.below(5) {
            0 | 1 => value.encode(&[]),
            2 | 3 => piece.encode(&[]),
            _ => foreign[random.below(foreign.len())].clone(),
        };
        if random.once_in(2) {
            random.damage(&mut stored);
        }

        let is_whole = |extents: &[Extent]| {
            let sum = extents.iter().try_fold(0_u64, |sum, extent| sum.checked_add(extent.size));
            let is_inside = |extent: &Extent| {
                extent.start.checked_add(extent.size).is_some_and(|end| end <= extent.chunk.length)
            };
            sum.filter(|_| extents.iter().all(is_inside))
        };
        if let Ok(value) = ValueRecord::decode("key", &stored) {
            let sum = value.pieces.iter().try_fold(0_u64, |sum, piece| sum.checked_add(piece.size));
            assert_eq!(sum, Some(value.size()), "nobody can say how large it is");
            for piece in value.pieces.iter().filter(|piece| !piece.extents.is_empty()) {
                assert_eq!(is_whole(&piece.extents), Some(piece.size), "{piece:?}");
            }
            assert_eq!(ValueRecord::decode("key", &value.encode(&stored)).expect("it is one"), value);
        }
        if let Ok(piece) = PieceRecord::decode("key", &stored) {
            assert!(is_whole(&piece.extents).is_some(), "nobody can say how large it is: {piece:?}");
            assert_eq!(PieceRecord::decode("key", &piece.encode(&stored)).expect("it is one"), piece);
        }
        let _ = encoding::decode_object("key", &stored);

        // Everything that reads records of pieces
        let id = Uuid::from_u128(1);
        let key = format!("piece:{id}");
        store.record_put(&key, stored, None).await.expect("writes it");
        for read in [Read::Fresh, Read::Cached] {
            let found = catalog.piece_get(id, read).await;
            let known = catalog.piece_known(id);
            assert!(known.is_none() || found.is_ok_and(|found| found == known));
        }
        let found = catalog.piece_find(id).await;
        let page = catalog.piece_walk(None, 10).await.expect("it goes on behind what is damaged");
        assert_eq!((page.found.len(), page.damaged.len()), if found.is_ok() { (1, 0) } else { (0, 1) });
        catalog.record_remove(&key).await.expect("deletes it");
    })
    .await;
}

/// Whoever finds a chunk looks for the key that its owner names.
#[compio::test]
async fn test_no_owner_of_a_value_stops_who_reads_it() {
    run(MOST_BYTES, async |random: &mut Random| {
        let (key, partition) = (random.text(30), random_text(random));
        let owner = ValueOwner {
            namespace: Uuid::from_u128(random.number().into()),
            pieces: (0..=random.below(3)).map(|_| Uuid::from_u128(random.number().into())).collect(),
            partition: partition.as_deref(),
            key: &key,
            is_numbered: random.once_in(2),
        };
        let text = ChunkOwner::value(&owner).expect("it is short");
        assert_eq!(text.as_value().as_ref(), Some(&owner));
        let text = random
            .damage_text(text.as_str(), &["value:", "numbered:", ":", ",", "-", "18446744073709551615"]);
        if let Ok(read) = text.parse::<ChunkOwner>()
            && let Some(owner) = read.as_value()
        {
            assert_eq!(read.as_str(), text);
            if let Ok(again) = ChunkOwner::value(&owner) {
                assert_eq!(again.as_value(), Some(owner));
            }
        }
    })
    .await;
}
