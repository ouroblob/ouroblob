use ouroblob_meta::Expected;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPut;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::MetaCache;
use ouroblob_meta::WriteFault;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use super::*;
use crate::Chunk;
use crate::Holder;
use crate::MemoryCatalog;

const LIMIT: Duration = Duration::from_secs(60);

fn chunk(shelf: u64) -> Chunk {
    let offset = Offset { shelf: ShelfId::new(shelf), volume: VolumeId::new(1), position: 4096 };
    Chunk { length: 10, crc32c: 7, offsets: vec![offset] }
}

fn piece(shelf: u64) -> PieceRecord {
    let holder =
        Holder { namespace: Uuid::from_u128(3), partition: None, key: "key".to_owned(), is_numbered: false };
    PieceRecord { extents: vec![chunk(shelf).into()], holders: vec![holder] }
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_record_of_a_piece_changes_only_as_it_was_read() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect());
    let id = Uuid::from_u128(1);
    let put = async |shelf, found: Option<&FoundPiece>| {
        catalog.piece_put(id, &piece(shelf), found, Stopwatch::start(), LIMIT).await.expect("the store works")
    };
    let find = async || catalog.piece_find(id).await.expect("the store works");
    assert_eq!(find().await, None);
    assert!(put(1, None).await);
    assert!(put(1, None).await, "it says this already");
    assert!(!put(2, None).await, "somebody was faster");
    let first = find().await.expect("it is there");
    assert_eq!(first.record, piece(1));
    assert!(put(2, Some(&first)).await);
    assert!(!put(3, Some(&first)).await, "it has changed");
    assert_eq!(catalog.piece_get(id, Read::Cached).await.expect("works"), Some(piece(2)));

    assert!(!catalog.piece_delete(id, &first).await.expect("works"), "it has changed");
    let second = find().await.expect("it is there");
    assert!(catalog.piece_delete(id, &second).await.expect("works"));
    assert!(!put(3, Some(&second)).await, "it is gone");
    assert_eq!(find().await, None);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_record_of_a_piece_is_written_in_time_and_only_after_the_upgrade() {
    let store = MemoryStore::new();
    let (meta, id) = (store.connect(), Uuid::from_u128(1));
    let catalog = MemoryCatalog::new(meta.clone());
    let put = async |limit| catalog.piece_put(id, &piece(1), None, Stopwatch::start(), limit).await;
    assert!(matches!(put(Duration::ZERO).await, Err(Error::TooSlow)));
    meta.config_set(CLUSTER_FORMAT, 2).await.expect("works");
    assert!(matches!(put(LIMIT).await, Err(Error::NotUpgraded)));
    assert_eq!(catalog.piece_find(id).await.expect("works"), None);

    // The answer is lost, and the client writes it again
    meta.config_set(CLUSTER_FORMAT, 3).await.expect("works");
    store.fail_write(0, WriteFault::Repeated);
    assert!(put(LIMIT).await.expect("works"));
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_all_records_of_pieces_are_found_page_by_page() {
    let meta = MemoryStore::new().connect();
    let catalog = MemoryCatalog::new(meta.clone());
    for id in 1..=5 {
        let started = Stopwatch::start();
        let id = Uuid::from_u128(id);
        assert!(catalog.piece_put(id, &piece(1), None, started, LIMIT).await.expect("works"));
    }
    meta.record_put("piece:x", Vec::new(), None).await.expect("works");
    let (mut found, mut damaged, mut start) = (Vec::new(), 0, None);
    loop {
        let page = catalog.piece_walk(start.as_deref(), 2).await.expect("works");
        found.extend(page.found.into_iter().map(|(id, _)| id.as_u128()));
        damaged += page.damaged.len();
        start = page.next;
        if start.is_none() {
            break;
        }
    }
    assert_eq!((found, damaged), ((1..=5).collect(), 1));
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_keys_with_numbers_are_found_by_their_pieces() {
    let keys = MemoryNamespace::new(KeyOrder::Hierarchical).connect("test");
    let value = |id| {
        let id = Uuid::from_u128(id);
        ValueRecord { pieces: vec![Piece { id, size: 0, extents: Vec::new() }], ..ValueRecord::default() }
    };
    // Twice the same one, as if the first answer was lost
    for id in [1, 2, 2] {
        let put = KeyPut {
            key: "log/".to_owned(),
            value: value(id).encode(&[]).into(),
            expected: Expected::Any,
            partition: Some("log".to_owned()),
            steps: vec![1],
            indexes: vec![piece_index(Uuid::from_u128(id))],
            is_ephemeral: false,
        };
        keys.put(put).await.expect("works").expect("without a condition");
    }
    let find = async |id| numbered_values(&keys, Uuid::from_u128(id), Some("log")).await.expect("works");
    assert_eq!(find(1).await, [value(1)]);
    assert_eq!(find(2).await, [value(2), value(2)]);
    assert_eq!(find(3).await, []);
}

#[test]
fn test_an_object_is_a_value_with_one_piece() {
    let mut object = ObjectRecord {
        id: Uuid::from_u128(5),
        created_ms: 1,
        size: 10,
        etag: String::new(),
        checksum: None,
        headers: Default::default(),
        metadata: [("a".to_owned(), "b".to_owned())].into(),
        tags: Default::default(),
        tagged: None,
        contents: Contents::Chunks(vec![chunk(1)]),
        replaced: Vec::new(),
    };
    let value = ValueRecord::of_object(&object).expect("it has chunks");
    assert_eq!((value.size(), &value.attributes), (10, &object.metadata));
    assert_eq!(value.pieces[0].extents, [chunk(1).into()]);
    object.contents = Contents::Parts { upload: Uuid::from_u128(6), parts: Vec::new() };
    assert_eq!(ValueRecord::of_object(&object), None);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_process_knows_a_piece_once_it_has_read_it() {
    let catalog = MemoryCatalog::new(MemoryStore::new().connect_with(MetaCache::new(1 << 20)));
    let id = Uuid::from_u128(1);
    assert_eq!(catalog.piece_known(id), None);
    assert!(catalog.piece_put(id, &piece(1), None, Stopwatch::start(), LIMIT).await.expect("works"));
    catalog.piece_get(id, Read::Cached).await.expect("works");
    assert_eq!(catalog.piece_known(id), Some(piece(1)));
}
