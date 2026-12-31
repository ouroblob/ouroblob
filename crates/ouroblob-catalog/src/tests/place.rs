use ouroblob_meta::Expected;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPut;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::MemoryStore;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use super::*;
use crate::MemoryCatalog;
use crate::Piece;
use crate::piece_index;

const PIECE: Uuid = Uuid::from_u128(1);
const OLD_MS: u64 = 1000;

fn at(shelf: u64) -> Offset {
    Offset { shelf: ShelfId::new(shelf), volume: VolumeId::new(1), position: 4096 }
}

/// A chunk with copies on three shelves, from this one on.
fn chunk(first: u64) -> Chunk {
    Chunk { length: 10, crc32c: 7, offsets: (first..first + 3).map(at).collect() }
}

fn value(id: Uuid, extents: Vec<Extent>) -> Option<ValueRecord> {
    Some(ValueRecord { pieces: vec![Piece { id, size: 10, extents }], ..ValueRecord::default() })
}

fn found(extents: Vec<Extent>) -> PieceRecord {
    PieceRecord { extents, holders: Vec::new() }
}

#[test]
fn test_without_a_record_the_first_places_count() {
    let keys = [value(PIECE, vec![chunk(1).into()])];
    let look = |shelf| Place::of_piece(at(shelf), PIECE, None, &keys, OLD_MS);
    assert_eq!(look(2), Place::Used(chunk(1)));
    assert_eq!(look(4), Place::Unused);
}

#[test]
fn test_with_a_record_only_its_places_count() {
    let keys = [value(PIECE, vec![chunk(1).into()])];
    let moved = found(vec![chunk(4).into()]);
    let look =
        |shelf, changed_ms| Place::of_piece(at(shelf), PIECE, Some((&moved, changed_ms)), &keys, OLD_MS);
    assert_eq!(look(5, OLD_MS), Place::Used(chunk(4)));
    assert_eq!(look(1, OLD_MS), Place::Unused, "it was moved long ago");
    assert_eq!((look(5, OLD_MS + 1), look(1, OLD_MS + 1)), (Place::Used(chunk(4)), Place::Unclear));
}

#[test]
fn test_a_piece_is_needed_as_long_as_one_key_has_it() {
    let other = value(Uuid::from_u128(2), vec![chunk(1).into()]);
    let has_it = value(PIECE, vec![chunk(1).into()]);
    let look = |keys: &[_], found: Option<_>| Place::of_piece(at(1), PIECE, found, keys, OLD_MS);
    assert_eq!(look(&[None, other.clone()], None), Place::Unused);
    assert_eq!(look(&[None, other.clone(), has_it], None), Place::Used(chunk(1)));
    // It may be on its way to another key
    let just = found(vec![chunk(1).into()]);
    assert_eq!(look(&[None, other], Some((&just, OLD_MS + 1))), Place::Unclear);
}

#[test]
fn test_what_nobody_understands_stays() {
    let part = Extent { chunk: chunk(1), start: 2, size: 3 };
    let look = |extents| Place::of_piece(at(1), PIECE, None, &[value(PIECE, extents)], OLD_MS);
    assert_eq!(look(vec![part]), Place::Unclear);
    assert_eq!(look(Vec::new()), Place::Unclear, "its record is lost");
}

#[test]
fn test_a_chunk_is_used_if_one_of_its_pieces_is() {
    use Place::*;
    assert_eq!(Used(chunk(1)).or(Unused), Used(chunk(1)));
    assert_eq!(Unused.or(Used(chunk(1))), Used(chunk(1)));
    assert_eq!(Unused.or(Unused), Unused);
    assert_eq!(Unused.or(Unclear), Unclear);
    assert_eq!(Used(chunk(1)).or(Used(chunk(2))), Unclear);
}

#[compio::test]
async fn test_a_place_is_found_by_the_owner_of_its_chunk() {
    let [home, other, gone] = [10, 11, 12].map(Uuid::from_u128);
    let store = MemoryStore::new();
    let catalog = MemoryCatalog::new(store.connect());
    let spaces = [home, other].map(|id| (id, MemoryNamespace::new(KeyOrder::Natural).connect("test")));
    let keys = async |id| Ok(spaces.iter().find(|(space, _)| *space == id).map(|(_, keys)| keys.clone()));
    let write = async |space: usize, key: &str, partition: Option<&str>, value: ValueRecord| {
        let steps = if key.ends_with('/') { vec![1] } else { Vec::new() };
        let indexes = if steps.is_empty() { Vec::new() } else { vec![piece_index(PIECE)] };
        let put = KeyPut {
            key: key.to_owned(),
            value: value.encode(&[]).into(),
            expected: Expected::Any,
            partition: partition.map(str::to_owned),
            steps,
            indexes,
            is_ephemeral: false,
        };
        spaces[space].1.put(put).await.expect("works").expect("without a condition").0
    };
    let owner = |namespace, key, partition, is_numbered| ValueOwner {
        namespace,
        pieces: vec![PIECE],
        partition,
        key,
        is_numbered,
    };
    let look = async |owner: ValueOwner<'_>, shelf| {
        let old_ms = store.time_ms() + 1;
        place_find(&catalog, keys, &owner, at(shelf), old_ms).await.expect("works")
    };
    let has_it = || value(PIECE, vec![chunk(1).into()]).expect("it is one");

    // Only with its partition, and never if nobody knows the namespace
    let mine = owner(home, "a", Some("p"), false);
    assert_eq!(look(mine.clone(), 1).await, Place::Unused);
    write(0, "a", Some("p"), has_it()).await;
    assert_eq!(look(mine.clone(), 1).await, Place::Used(chunk(1)));
    assert_eq!(look(mine.clone(), 4).await, Place::Unused);
    assert_eq!(look(owner(gone, "a", None, false), 1).await, Place::Unclear);

    // By the index
    assert_eq!(look(owner(other, "log/", Some("p"), true), 1).await, Place::Unused);
    let numbered = write(1, "log/", Some("p"), has_it()).await;
    assert_eq!(look(owner(other, "log/", Some("p"), true), 1).await, Place::Used(chunk(1)));

    // By a key that is noted in the record of the piece
    spaces[0].1.delete("a", Expected::Any, Some("p")).await.expect("works");
    assert_eq!(look(mine.clone(), 1).await, Place::Unused);
    let holder = Holder { namespace: other, partition: Some("p".to_owned()), key: numbered };
    let record = PieceRecord { extents: vec![chunk(4).into()], holders: vec![holder] };
    let started = Stopwatch::start();
    let put = catalog.piece_put(PIECE, &record, None, started, Duration::from_secs(9)).await;
    assert!(put.expect("works"));
    assert_eq!(look(mine.clone(), 5).await, Place::Used(chunk(4)));
    assert_eq!(look(mine.clone(), 1).await, Place::Unused, "it has moved");
    let just = place_find(&catalog, keys, &mine, at(1), 0).await.expect("works");
    assert_eq!(just, Place::Unclear, "it has moved just now");
}

#[compio::test]
async fn test_a_move_changes_only_the_record_of_the_piece() {
    let store = MemoryStore::new();
    let catalog = MemoryCatalog::new(store.connect());
    let space = MemoryNamespace::new(KeyOrder::Natural).connect("test");
    let keys = async |_| Ok(Some(space.clone()));
    let owner = ValueOwner {
        namespace: Uuid::nil(),
        pieces: vec![PIECE],
        partition: None,
        key: "a",
        is_numbered: false,
    };
    let limit = Duration::from_secs(9);
    let shift = async |old: u64, new: u64, limit| {
        let (old, new) = (chunk(old).offsets, chunk(new).offsets);
        place_move(&catalog, keys, &owner, (&old, &new), Stopwatch::start(), limit).await
    };
    assert!(!shift(1, 11, limit).await.expect("works"), "nobody has it");

    let extents = vec![chunk(1).into(), chunk(4).into()];
    let first = value(PIECE, extents).expect("it is one").encode(&[]);
    let put = KeyPut { key: "a".to_owned(), value: first.into(), ..KeyPut::default() };
    let (_, version) = space.put(put).await.expect("works").expect("without a condition");
    assert!(matches!(shift(1, 11, Duration::ZERO).await, Err(Error::TooSlow)));
    assert!(shift(1, 11, limit).await.expect("works"));
    assert!(shift(1, 11, limit).await.expect("works"), "it is done already");
    assert!(shift(4, 14, limit).await.expect("works"));
    assert!(!shift(4, 24, limit).await.expect("works"), "it isn't there any more");

    let found = catalog.piece_find(PIECE).await.expect("works").expect("it is there");
    assert_eq!(found.record.extents, [chunk(11).into(), chunk(14).into()]);
    let key = space.get("a", Nearest::Equal, &KeyPlace::default()).await.expect("works").expect("is there");
    assert_eq!(key.version.id, version.id, "the key was never written");
}
