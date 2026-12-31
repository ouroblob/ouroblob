use ouroblob_meta::Expected;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPut;
use ouroblob_meta::MemoryKeys;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::MemoryStore;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use super::*;
use crate::MemoryCatalog;
use crate::piece_index;

const PIECE: Uuid = Uuid::from_u128(1);
const HOME: Uuid = Uuid::from_u128(10);
const OLD_MS: u64 = 1000;
const LIMIT: Duration = Duration::from_secs(9);

fn at(shelf: u64) -> Offset {
    Offset { shelf: ShelfId::new(shelf), volume: VolumeId::new(1), position: 4096 }
}

/// A chunk with copies on three shelves, from this one on.
fn chunk(first: u64) -> Chunk {
    Chunk { length: 10, crc32c: 7, offsets: (first..first + 3).map(at).collect() }
}

fn value(id: Uuid, extents: Vec<Extent>) -> ValueRecord {
    let size = extents.iter().map(|extent| extent.size).sum();
    ValueRecord { pieces: vec![Piece { id, size, extents }], ..ValueRecord::default() }
}

fn record(extents: Vec<Extent>) -> PieceRecord {
    PieceRecord { extents, holders: Vec::new() }
}

#[test]
fn test_without_a_record_the_first_places_count() {
    let values = [value(PIECE, vec![chunk(1).into()])];
    let look = |shelf| Place::of_piece(at(shelf), PIECE, None, &values, OLD_MS);
    assert_eq!((look(2), look(4)), (Place::Used(chunk(1)), Place::Unused));
}

#[test]
fn test_with_a_record_only_its_places_count() {
    let values = [value(PIECE, vec![chunk(1).into()])];
    let moved = record(vec![chunk(4).into()]);
    let look =
        |shelf, changed_ms| Place::of_piece(at(shelf), PIECE, Some((&moved, changed_ms)), &values, OLD_MS);
    assert_eq!((look(5, OLD_MS), look(1, OLD_MS)), (Place::Used(chunk(4)), Place::Unused));
    // Somebody may still read it where it was
    assert_eq!((look(5, OLD_MS + 1), look(1, OLD_MS + 1)), (Place::Used(chunk(4)), Place::Left));
}

#[test]
fn test_a_piece_is_needed_as_long_as_one_key_has_it() {
    let other = || value(Uuid::from_u128(2), vec![chunk(1).into()]);
    let look = |values: &[_], found| Place::of_piece(at(1), PIECE, found, values, OLD_MS);
    assert_eq!(look(&[], None), Place::Unused);
    assert_eq!(look(&[other()], None), Place::Unused);
    let has_it = value(PIECE, vec![chunk(1).into()]);
    assert_eq!(look(&[other(), has_it], None), Place::Used(chunk(1)));
    // It may be on its way to another key
    let just = record(vec![chunk(1).into()]);
    assert_eq!(look(&[other()], Some((&just, OLD_MS + 1))), Place::Left);
}

#[test]
fn test_what_nobody_understands_stays() {
    let look = |value| Place::of_piece(at(1), PIECE, None, &[value], OLD_MS);
    let part = Extent { chunk: chunk(1), start: 2, size: 3 };
    assert_eq!(look(value(PIECE, vec![part])), Place::Unclear);
    let mut lost = value(PIECE, Vec::new());
    lost.pieces[0].size = 10;
    assert_eq!(look(lost), Place::Unclear, "its record is lost");
}

#[test]
fn test_a_chunk_is_used_if_one_of_its_pieces_is() {
    use Place::*;
    assert_eq!(Used(chunk(1)).or(Unused), Used(chunk(1)));
    assert_eq!(Left.or(Used(chunk(1))), Used(chunk(1)));
    assert_eq!((Unused.or(Unused), Unused.or(Left), Left.or(Unclear)), (Unused, Left, Unclear));
    assert_eq!(Used(chunk(1)).or(Used(chunk(2))), Unclear);
}

/// A cluster with one namespace of users.
struct Scene {
    store: MemoryStore,
    catalog: MemoryCatalog,
    keys: MemoryKeys,
}

impl Scene {
    fn new() -> Self {
        let (store, namespace) = (MemoryStore::new(), MemoryNamespace::new(KeyOrder::Hierarchical));
        store.add_namespace(HOME, namespace.clone());
        Self { catalog: MemoryCatalog::new(store.connect()), keys: namespace.connect("test"), store }
    }

    /// Writes a key that has the piece, and returns the owner of its chunks. A key with a `/` at the
    /// end and a partition gets a number.
    async fn put(&self, key: &str, partition: Option<&str>, extents: Vec<Extent>) -> ChunkOwner {
        let is_numbered = key.ends_with('/') && partition.is_some();
        let partition = partition.map(str::to_owned);
        let indexes = if is_numbered { vec![piece_index(PIECE)] } else { Vec::new() };
        let record =
            ValueRecord { indexes: indexes.clone(), partition: partition.clone(), ..value(PIECE, extents) };
        let put = KeyPut {
            key: key.to_owned(),
            value: record.encode(&[]).into(),
            partition: partition.clone(),
            steps: if is_numbered { vec![1] } else { Vec::new() },
            indexes,
            ..KeyPut::default()
        };
        self.keys.put(put).await.expect("works").expect("without a condition");
        owner(HOME, key, partition.as_deref(), is_numbered)
    }

    /// Looks a while after the last change.
    async fn look(&self, owner: &ChunkOwner, shelf: u64) -> Place {
        self.catalog.place_find(owner, at(shelf), self.store.time_ms() + 1).await.expect("works").0
    }

    async fn shift(&self, owner: &ChunkOwner, old: u64, new: u64) -> bool {
        let (old, new) = (chunk(old).offsets, chunk(new).offsets);
        self.catalog.chunk_replace(owner, &old, &new, Stopwatch::start(), LIMIT).await.expect("works")
    }

    async fn walk(&self, limit: usize) -> (Vec<WalkedPiece>, usize) {
        let (mut found, mut damaged, mut start) = (Vec::new(), 0, None);
        loop {
            let page = self.catalog.value_walk(HOME, start.as_deref(), limit).await.expect("works");
            found.extend(page.found);
            damaged += page.damaged.len();
            start = page.next;
            if start.is_none() {
                return (found, damaged);
            }
        }
    }
}

fn owner(namespace: Uuid, key: &str, partition: Option<&str>, is_numbered: bool) -> ChunkOwner {
    ChunkOwner::value(&ValueOwner { namespace, pieces: vec![PIECE], partition, key, is_numbered })
        .expect("it is short")
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_place_is_found_by_the_owner_of_its_chunk() {
    let scene = Scene::new();
    // Never if nobody knows the namespace
    let mine = owner(HOME, "a", Some("p"), false);
    assert_eq!(scene.look(&mine, 1).await, Place::Unused);
    assert_eq!(scene.put("a", Some("p"), vec![chunk(1).into()]).await, mine);
    assert_eq!(scene.look(&mine, 1).await, Place::Used(chunk(1)));
    assert_eq!(scene.look(&mine, 4).await, Place::Unused);
    assert_eq!(scene.look(&owner(Uuid::from_u128(9), "a", None, false), 1).await, Place::Unclear);

    // By the index
    let numbered = owner(HOME, "log/", Some("p"), true);
    assert_eq!(scene.look(&numbered, 1).await, Place::Unused);
    assert_eq!(scene.put("log/", Some("p"), vec![chunk(1).into()]).await, numbered);
    assert_eq!(scene.look(&numbered, 1).await, Place::Used(chunk(1)));
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_move_changes_only_the_record_of_the_piece() {
    let scene = Scene::new();
    assert!(!scene.shift(&owner(HOME, "a", None, false), 1, 11).await, "nobody has it");
    let owner = scene.put("a", None, vec![chunk(1).into(), chunk(4).into()]).await;
    let get = async || {
        let found = scene.keys.get("a", Nearest::Equal, &KeyPlace::default()).await;
        found.expect("works").expect("it is there")
    };
    let before = get().await;
    let (old, new) = (chunk(1).offsets, chunk(11).offsets);
    let late = scene.catalog.chunk_replace(&owner, &old, &new, Stopwatch::start(), Duration::ZERO);
    assert!(matches!(late.await, Err(Error::TooSlow)));
    assert!(scene.shift(&owner, 1, 11).await);
    assert!(scene.shift(&owner, 1, 11).await, "it is done already");
    assert!(scene.shift(&owner, 4, 14).await);
    assert!(!scene.shift(&owner, 4, 24).await, "it isn't there any more");

    let found = scene.catalog.piece_find(PIECE).await.expect("works").expect("it is there").record;
    assert_eq!(found.extents, [chunk(11).into(), chunk(14).into()]);
    assert_eq!(found.holders, [Holder::from(&owner.as_value().expect("it is one"))]);
    assert_eq!(get().await, before, "the key was never written");
    assert_eq!(scene.look(&owner, 15).await, Place::Used(chunk(14)));
    assert_eq!(scene.look(&owner, 1).await, Place::Unused);
    let just = scene.catalog.place_find(&owner, at(1), 0).await.expect("works").0;
    assert_eq!(just, Place::Left, "it has moved just now");
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_all_pieces_are_found_where_they_are_now() {
    let scene = Scene::new();
    let mut owners = Vec::new();
    // Also the same key with other partitions, and one with a number
    for (key, partition) in
        [("a", None), ("a", Some("p")), ("a", Some("q")), ("b//", None), ("c/", Some("p"))]
    {
        owners.push(scene.put(key, partition, vec![chunk(1).into()]).await);
    }
    assert!(scene.shift(&owners[0], 1, 4).await);
    let foreign = KeyPut { key: "d".to_owned(), value: "text".into(), ..KeyPut::default() };
    scene.keys.put(foreign).await.expect("works");
    // Two partitions can be on the same shard, and are one key there
    let keys = scene.keys.list("", "", &KeyPlace::default()).await.expect("works").count().await;
    assert!(keys >= 5, "{keys}");
    for limit in [1, 2, 100] {
        let (mut found, damaged) = scene.walk(limit).await;
        found.dedup();
        assert_eq!((found.len(), damaged), (keys - 1, 1), "{limit}");
        assert!(found.iter().all(|piece| piece.chunks == [chunk(4)]));
        let is_known = |piece: &WalkedPiece| owners.contains(&piece.owner);
        assert!(found.iter().filter(|piece| is_known(piece)).count() == keys - 2, "all but the number");
        let numbered =
            found.iter().filter_map(|piece| piece.owner.as_value()).find(|owner| owner.is_numbered);
        assert_eq!(numbered.expect("there is one").partition, Some("p"));
    }
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_record_of_a_piece_is_unneeded_once_no_key_has_it() {
    let scene = Scene::new();
    let owner = scene.put("log/", Some("p"), vec![chunk(1).into()]).await;
    assert!(scene.shift(&owner, 1, 4).await);
    let unneeded = async |old_ms| scene.catalog.piece_unneeded(PIECE, old_ms).await.expect("works");
    let now = scene.store.time_ms() + 1;
    assert_eq!(unneeded(now).await, None);

    let mut keys = scene.keys.list("", "", &KeyPlace::default()).await.expect("works");
    while let Some(key) = keys.try_next().await.expect("works") {
        scene.keys.delete(&key, Expected::Any, Some("p")).await.expect("works");
    }
    assert_eq!(unneeded(0).await, None, "it is too new");
    let found = unneeded(now).await.expect("nobody has it");
    assert!(scene.catalog.piece_delete(PIECE, &found).await.expect("works"));

    // Nobody can tell who has it
    let record = record(vec![chunk(1).into()]);
    assert!(scene.catalog.piece_put(PIECE, &record, None, Stopwatch::start(), LIMIT).await.expect("works"));
    assert_eq!(unneeded(scene.store.time_ms() + 1).await, None);
}
