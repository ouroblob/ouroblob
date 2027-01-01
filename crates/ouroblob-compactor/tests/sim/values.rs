//! The data of values, which users keep under keys of their own. Only they change those, so all that
//! the compactor does goes into the records of the pieces.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use futures_util::future::join;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Holder;
use ouroblob_catalog::Piece;
use ouroblob_catalog::PieceRecord;
use ouroblob_catalog::Pieces;
use ouroblob_catalog::Read;
use ouroblob_catalog::ValueOwner;
use ouroblob_catalog::ValueRecord;
use ouroblob_catalog::piece_index;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::Nodes;
use ouroblob_compactor::Numbers;
use ouroblob_compactor::VolumeKey;
use ouroblob_meta::Expected;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::Keys;
use ouroblob_meta::MemoryKeys;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::Nearest;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfState;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::group::rounds;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;
use crate::scene::long;
use crate::scene::options;

/// The id of the namespace.
const HOME: Uuid = Uuid::from_u128(77);
/// The id of another one, which comes first.
const AWAY: Uuid = Uuid::from_u128(76);

/// Users that keep values in a namespace of their own.
struct Users {
    scene: Rc<Scene>,
    keys: MemoryKeys,
    /// What each key must have: its piece, and the CRCs of its chunks.
    expected: RefCell<BTreeMap<String, (Uuid, Vec<u32>)>>,
}

/// So that what nobody needs goes away soon.
fn quick() -> CompactorOptions {
    CompactorOptions { compare_interval: 100 * SECOND, ..options() }
}

fn sum(numbers: &[Numbers], of: fn(&Numbers) -> u64) -> u64 {
    numbers.iter().map(of).sum()
}

fn owner_of<'a>(key: &'a str, piece: Uuid) -> ValueOwner<'a> {
    // As if they were given to many clients
    let partition = Some(if key.len().is_multiple_of(2) { "even" } else { "odd" });
    ValueOwner { namespace: HOME, pieces: vec![piece], partition, key, is_numbered: false }
}

impl Users {
    async fn new(nodes: u64) -> Self {
        let (scene, namespace) = (Scene::new(nodes).await, MemoryNamespace::new(KeyOrder::Hierarchical));
        scene.store.add_namespace(HOME, namespace.clone());
        Self { scene, keys: namespace.connect("users"), expected: RefCell::default() }
    }

    async fn close(&self) {
        for node in self.scene.nodes() {
            if node.running().is_ok() {
                node.close().await;
            }
        }
    }

    /// Writes a value. A key that ends with a `/` gets a number.
    async fn put(&self, key: &str) {
        let (piece, is_numbered) = (Uuid::new_v4(), key.ends_with('/'));
        let owner = ValueOwner { is_numbered, ..owner_of(key, piece) };
        let id = ChunkOwner::value(&owner).expect("it is short");
        let (chunks, _) = loop {
            if let Ok(written) = self.scene.client.chunks_write(&id, Duration::ZERO).await {
                break written;
            }
        };
        let crcs = chunks.iter().map(|chunk| chunk.crc32c).collect();
        let key = self.write_key(&owner, piece, chunks).await;
        self.expected.borrow_mut().insert(key, (piece, crcs));
    }

    async fn write_key(&self, owner: &ValueOwner<'_>, piece: Uuid, chunks: Vec<Chunk>) -> String {
        let size = chunks.iter().map(|chunk| chunk.length).sum();
        let piece = Piece { id: piece, size, extents: chunks.into_iter().map(Into::into).collect() };
        let indexes = if owner.is_numbered { vec![piece_index(piece.id)] } else { Vec::new() };
        let partition = owner.partition.map(str::to_owned);
        let value = ValueRecord {
            pieces: vec![piece],
            indexes: indexes.clone(),
            partition: partition.clone(),
            ..ValueRecord::default()
        };
        let put = KeyPut {
            key: owner.key.to_owned(),
            value: value.encode(&[]).into(),
            partition,
            steps: if owner.is_numbered { vec![1] } else { Vec::new() },
            indexes,
            ..KeyPut::default()
        };
        self.keys.put(put).await.expect("the store works").expect("without a condition").0
    }

    async fn get(&self, key: &str) -> Option<KeyRecord> {
        // The key of one with a number has the same length each time
        let partition = if key.contains("/-") { &key[..=key.find('/')?] } else { key };
        let partition = owner_of(partition, HOME).partition.map(str::to_owned);
        let place = KeyPlace { partition, index: None };
        self.keys.get(key, Nearest::Equal, &place).await.expect("the store works")
    }

    async fn delete(&self, key: &str) {
        let partition = owner_of(key, HOME).partition;
        self.keys.delete(key, Expected::Any, partition).await.expect("the store works");
        self.expected.borrow_mut().remove(key);
    }

    async fn piece(&self, piece: Uuid) -> Option<PieceRecord> {
        self.scene.client.catalog.piece_get(piece, Read::Fresh).await.expect("the store works")
    }

    /// Returns the chunks of a value where they are now.
    async fn chunks(&self, key: &str) -> Vec<Chunk> {
        let found = self.get(key).await.unwrap_or_else(|| panic!("{key} is gone"));
        let mut value = ValueRecord::decode(key, &found.value).expect("it is whole");
        let piece = value.pieces.remove(0);
        let extents = self.piece(piece.id).await.map_or(piece.extents, |record| record.extents);
        extents.into_iter().map(|extent| extent.chunk).collect()
    }

    /// Reads all values, of which each chunk must have so many copies or be in a group. Returns the
    /// volumes that have them.
    async fn check(&self, copies: usize) -> BTreeSet<VolumeKey> {
        let expected = self.expected.borrow().clone();
        let mut volumes = BTreeSet::new();
        for (key, (_, crcs)) in expected {
            let chunks = self.chunks(&key).await;
            assert_eq!(chunks.iter().map(|chunk| chunk.crc32c).collect::<Vec<_>>(), crcs, "{key}");
            for chunk in chunks {
                let count = if self.scene.is_grouped(chunk.offsets[0]).await { 1 } else { copies };
                assert_eq!(chunk.offsets.len(), count, "{key}: {:?}", chunk.offsets);
                for offset in chunk.offsets {
                    let read = Nodes::chunk_read(&self.scene.client.nodes, offset, chunk.crc32c).await;
                    assert_eq!(read.expect("the copy is there").len() as u64, chunk.length);
                    volumes.insert(offset.into());
                }
            }
        }
        volumes
    }

    /// Returns all volumes with data that nobody writes to.
    async fn volumes(&self) -> BTreeSet<VolumeKey> {
        let mut all = BTreeSet::new();
        for node in self.scene.nodes() {
            let volumes = node.volumes().await.unwrap_or_default().into_iter();
            all.extend(volumes.filter(|volume| volume.closed_ms.is_some()).map(|volume| volume.key));
        }
        all
    }

    /// Writes the record of the piece of a key, or writes it anew. Keys of all these namespaces may
    /// have the piece.
    async fn write_record(&self, key: &str, piece: Uuid, chunks: &[Chunk], namespaces: &[Uuid]) {
        let started = Stopwatch::start();
        let owner = owner_of(key, piece);
        let holder = |namespace: &Uuid| Holder::from(&ValueOwner { namespace: *namespace, ..owner.clone() });
        let extents = chunks.iter().cloned().map(Into::into).collect();
        let record = PieceRecord { extents, holders: namespaces.iter().map(holder).collect() };
        let catalog = &self.scene.client.catalog;
        let found = catalog.piece_find(piece).await.expect("the store works");
        let put = catalog.piece_put(piece, &record, found.as_ref(), started, MAX_WRITE_TIME).await;
        assert!(put.expect("it is in time"), "somebody else has changed it");
    }

    /// Deletes all keys, but leaves the records of their pieces.
    async fn orphan_all(&self, namespaces: &[Uuid]) {
        let expected = self.expected.borrow().clone();
        for (key, (piece, _)) in expected {
            self.write_record(&key, piece, &self.chunks(&key).await, namespaces).await;
            self.delete(&key).await;
        }
    }

    async fn records(&self) -> usize {
        let page = self.scene.client.catalog.piece_walk(None, 1000).await.expect("the store works");
        page.found.len() + page.damaged.len()
    }

    /// Lets another key have the piece of this one, which goes away then.
    async fn hand_over(&self, from: &str, to: &str) {
        let started = Stopwatch::start();
        let (piece, crcs) = self.expected.borrow()[from].clone();
        let (old, new) = (owner_of(from, piece), owner_of(to, piece));
        let catalog = &self.scene.client.catalog;
        let chunks = loop {
            let found = catalog.piece_find(piece).await.expect("the store works");
            let mut record = match &found {
                Some(found) => found.record.clone(),
                None => {
                    let extents = self.chunks(from).await.into_iter().map(Into::into).collect();
                    PieceRecord { extents, holders: vec![Holder::from(&old)] }
                }
            };
            record.holders.push(Holder::from(&new));
            let put = catalog.piece_put(piece, &record, found.as_ref(), started, MAX_WRITE_TIME).await;
            if put.expect("it is in time") {
                break record.extents.into_iter().map(|extent| extent.chunk).collect();
            }
        };
        sleep(SECOND.mul_f64(compio_sim::rand::f64() * 5.0)).await;
        self.write_key(&new, piece, chunks).await;
        self.expected.borrow_mut().insert(to.to_owned(), (piece, crcs));
        sleep(SECOND.mul_f64(compio_sim::rand::f64() * 5.0)).await;
        self.delete(from).await;
    }
}

/// Returns users with so many old values on so many nodes, and a compactor.
async fn old_values(nodes: u64, count: u32) -> (Users, SimCompactor) {
    let users = Users::new(nodes).await;
    for index in 0..count {
        users.put(&format!("key{index}")).await;
    }
    users.close().await;
    sleep(61 * SECOND).await;
    let (_, compactor) = users.scene.compactor(quick(), 0.0);
    (users, compactor)
}

#[compio_sim::test]
async fn test_lost_copies_of_values_are_replaced_and_no_key_changes() {
    let (users, compactor) = old_values(5, 20).await;
    let keys: Vec<_> = users.expected.borrow().keys().cloned().collect();
    let mut before = Vec::new();
    for key in &keys {
        before.push(users.get(key).await);
    }
    users.scene.nodes()[0].lose();
    let numbers = rounds(&compactor, 200).await;
    assert!(sum(&numbers, |round| round.copies_made) > 0);
    users.check(3).await;
    for (key, before) in keys.iter().zip(before) {
        assert_eq!(users.get(key).await, before, "only users write their keys");
    }
}

#[compio_sim::test]
async fn test_values_go_into_groups_and_the_copies_go_later() {
    let users = Users::new(8).await;
    for index in 0..60 {
        users.put(&format!("key{index}")).await;
    }
    for _ in 0..5 {
        users.put("log/").await;
    }
    users.close().await;
    sleep(61 * SECOND).await;
    let first = users.volumes().await;
    let (_, compactor) = users.scene.compactor(quick(), 0.0);
    // Whoever has read a key before may look for its data where it was for `min_age`
    let numbers = rounds(&compactor, 50).await;
    assert!(sum(&numbers, |round| round.groups_made) > 0);
    assert_eq!(sum(&numbers, |round| round.volumes_freed), 0);
    assert!(first.is_subset(&users.volumes().await));
    users.check(3).await;

    rounds(&compactor, 600).await;
    let used = users.check(3).await;
    assert!(first.iter().filter(|volume| !used.contains(volume)).count() > 5, "nothing has moved");
    let left: BTreeSet<_> = users.volumes().await.intersection(&first).copied().collect();
    assert!(left.is_subset(&used), "{left:?} are left of which only {used:?} are used");
}

#[compio_sim::test]
async fn test_the_data_and_the_records_of_deleted_values_go() {
    let (users, compactor) = old_values(8, 40).await;
    rounds(&compactor, 200).await;
    assert!(users.records().await > 0, "nothing has moved");
    let before = users.volumes().await;
    for index in 0..40 {
        users.delete(&format!("key{index}")).await;
    }
    rounds(&compactor, 1200).await;
    assert_eq!(users.records().await, 0);
    assert!(users.volumes().await.is_disjoint(&before));
}

/// A key can take the piece of another one, at any time.
#[compio_sim::test]
async fn test_a_piece_stays_that_goes_from_key_to_key() {
    let (users, compactor) = old_values(8, 12).await;
    let work = rounds(&compactor, 900);
    let hand_over = async {
        for turn in 0..8 {
            for index in 0..12 {
                users
                    .hand_over(
                        &format!("key{index}{}", "x".repeat(turn)),
                        &format!("key{index}{}", "x".repeat(turn + 1)),
                    )
                    .await;
            }
            sleep(SECOND * below(90) as u32).await;
        }
    };
    join(work, hand_over).await;
    rounds(&compactor, 600).await;
    assert_eq!(users.expected.borrow().len(), 12);
    let used = users.check(3).await;
    assert!(users.volumes().await.len() < used.len() + 20, "nothing is freed");
}

/// Two keys can have the same piece, and the one that the data names isn't there any more.
#[compio_sim::test]
async fn test_a_piece_stays_as_long_as_one_of_its_keys() {
    let (users, compactor) = old_values(8, 12).await;
    for index in 0..12 {
        users.hand_over(&format!("key{index}"), &format!("other{index}")).await;
    }
    rounds(&compactor, 900).await;
    users.check(3).await;
    for index in 0..12 {
        users.delete(&format!("other{index}")).await;
    }
    rounds(&compactor, 1200).await;
    assert_eq!((users.records().await, users.volumes().await.len()), (0, 0));
}

/// A part of the keys is away, and comes back.
#[compio_sim::test]
async fn test_nothing_is_freed_while_keys_may_be_lost() {
    let (users, compactor) = old_values(8, 40).await;
    rounds(&compactor, 300).await;
    let (volumes, records) = (users.volumes().await, users.records().await);
    let node = &users.scene.nodes()[0];
    let expected = users.expected.borrow().clone();
    users.scene.store.set_namespace_whole(HOME, false);
    let mut lost = Vec::new();
    for key in expected.keys() {
        let found = users.get(key).await.expect("it is there");
        let partition = owner_of(key, HOME).partition.map(str::to_owned);
        lost.push(KeyPut { key: key.clone(), value: found.value, partition, ..KeyPut::default() });
        users.delete(key).await;
    }
    node.change_state(ShelfState::Draining).await;
    let numbers = rounds(&compactor, 900).await;
    assert_eq!((sum(&numbers, |round| round.volumes_freed), users.records().await), (0, records));
    assert!(volumes.is_subset(&users.volumes().await));
    assert_eq!(node.state().await, ShelfState::Draining);
    assert!(numbers.iter().any(|round| round.problems > 0), "nobody is told");

    for put in lost {
        users.keys.put(put).await.expect("the store works").expect("without a condition");
    }
    users.expected.replace(expected);
    users.scene.store.set_namespace_whole(HOME, true);
    rounds(&compactor, 900).await;
    assert_eq!(node.state().await, ShelfState::Drained);
    node.lose();
    users.check(3).await;
}

/// A key of another namespace may have the piece, and that one has lost some.
#[compio_sim::test]
async fn test_nothing_is_freed_while_another_namespace_may_have_lost_its_key() {
    let (users, compactor) = old_values(8, 12).await;
    let namespace = MemoryNamespace::new(KeyOrder::Hierarchical);
    users.scene.store.add_namespace(AWAY, namespace);
    users.scene.store.set_namespace_whole(AWAY, false);
    users.orphan_all(&[HOME, AWAY]).await;
    let volumes = users.volumes().await;
    let numbers = rounds(&compactor, 600).await;
    assert_eq!((sum(&numbers, |round| round.volumes_freed), users.records().await), (0, 12));
    assert!(volumes.is_subset(&users.volumes().await));

    users.scene.store.set_namespace_whole(AWAY, true);
    rounds(&compactor, 1200).await;
    assert_eq!((users.records().await, users.volumes().await.len()), (0, 0));
}

/// Nobody goes over the keys of a namespace whose id is lost, so they are missing in the walk.
#[compio_sim::test]
async fn test_no_shelf_counts_as_empty_with_data_of_a_namespace_that_nobody_knows() {
    let users = Users::new(5).await;
    let owner = ValueOwner { namespace: AWAY, ..owner_of("key", Uuid::new_v4()) };
    let id = ChunkOwner::value(&owner).expect("it is short");
    let (chunks, _) =
        users.scene.client.chunks_write(&id, Duration::ZERO).await.expect("all nodes are there");
    users.close().await;
    sleep(61 * SECOND).await;
    let (_, compactor) = users.scene.compactor(quick(), 0.0);
    let nodes = users.scene.nodes();
    let node = nodes.iter().find(|node| node.shelf_id() == chunks[0].offsets[0].shelf).expect("there is one");
    node.change_state(ShelfState::Draining).await;
    // While it is there, its volumes would tell
    node.lose();
    rounds(&compactor, 600).await;
    assert_eq!(node.state().await, ShelfState::Draining);
    assert!(!users.volumes().await.is_empty(), "it is freed");

    let namespace = MemoryNamespace::new(KeyOrder::Hierarchical);
    users.scene.store.add_namespace(AWAY, namespace);
    rounds(&compactor, 600).await;
    assert_eq!(node.state().await, ShelfState::Drained);
}

/// The others are looked after all the same, but nobody knows what the keys there use.
#[compio_sim::test]
async fn test_a_namespace_that_cannot_be_read_stops_no_repairs() {
    let (users, compactor) = old_values(5, 20).await;
    let namespace = MemoryNamespace::new(KeyOrder::Hierarchical);
    users.scene.store.add_namespace(AWAY, namespace.clone());
    namespace.set_away(true);
    let node = &users.scene.nodes()[0];
    node.change_state(ShelfState::Draining).await;
    node.lose();
    // It asks for a minute each time that it goes over all keys
    rounds(&compactor, 100).await;
    users.check(3).await;
    assert_eq!(node.state().await, ShelfState::Draining);

    namespace.set_away(false);
    rounds(&compactor, 600).await;
    assert_eq!(node.state().await, ShelfState::Drained);
}

/// Another key may be about to get the piece, so its data counts as used where the record says.
#[compio_sim::test]
async fn test_no_shelf_counts_as_empty_that_only_the_record_of_a_piece_lists() {
    let (users, compactor) = old_values(5, 1).await;
    let (piece, _) = users.expected.borrow()["key0"].clone();
    let chunks = users.chunks("key0").await;
    let shelf = chunks[0].offsets[0].shelf;
    let nodes = users.scene.nodes();
    let node = nodes.iter().find(|node| node.shelf_id() == shelf).expect("there is one");
    users.orphan_all(&[HOME]).await;
    node.change_state(ShelfState::Draining).await;
    node.lose();
    for round in 0..15 {
        // It never gets old enough to be deleted
        users.write_record("key0", piece, &chunks, &[HOME]).await;
        rounds(&compactor, 30).await;
        assert_eq!(node.state().await, ShelfState::Draining, "{round}");
    }
    rounds(&compactor, 600).await;
    assert_eq!((users.records().await, node.state().await), (0, ShelfState::Drained));
}

/// The compactor only remembers some of the pieces that no key has. Those whose records somebody
/// else has deleted must not take the place of others for good.
#[compio_sim::test]
async fn test_all_records_go_though_only_some_are_remembered() {
    let (users, compactor) = old_values(5, 30).await;
    users.orphan_all(&[HOME]).await;
    sleep(61 * SECOND).await;
    // One look, but not two
    rounds(&compactor, 50).await;
    let catalog = &users.scene.client.catalog;
    let page = catalog.piece_walk(None, 1000).await.expect("the store works");
    assert_eq!(page.found.len(), 30);
    for (piece, _) in page.found {
        let found = catalog.piece_find(piece).await.expect("the store works").expect("it is there");
        assert!(catalog.piece_delete(piece, &found).await.expect("the store works"));
    }

    for index in 0..30 {
        users.put(&format!("new{index}")).await;
    }
    users.close().await;
    users.orphan_all(&[HOME]).await;
    rounds(&compactor, 900).await;
    assert_eq!((users.records().await, users.volumes().await.len()), (0, 0));
}

/// The same, but one is only away for a moment in each round. The others take some time.
#[compio_sim::test]
async fn test_a_look_does_not_count_during_which_a_key_was_away() {
    let (users, compactor) = old_values(4, 1).await;
    let nodes = users.scene.nodes();
    let offsets: Vec<_> = users.chunks("key0").await.into_iter().flat_map(|chunk| chunk.offsets).collect();
    let node = nodes.iter().find(|node| node.shelf_id() == offsets[0].shelf).expect("there is one");
    // The others aren't there, but lack copies, which takes the walk some time
    node.change_state(ShelfState::Draining).await;
    for index in 0..30 {
        users.put(&format!("later{index}")).await;
    }
    let is_free = |shelf| offsets.iter().all(|offset| offset.shelf != shelf);
    let last = nodes.iter().find(|node| is_free(node.shelf_id()));
    // Nothing can leave the shelf, as there are too few others for another copy
    last.unwrap_or(&nodes[3]).lose();
    users.close().await;
    sleep(120 * SECOND).await;
    let found = users.get("key0").await.expect("it is there");
    let partition = owner_of("key0", HOME).partition;
    for round in 0..60 {
        let back = async {
            users.scene.store.set_namespace_whole(HOME, false);
            let deleted = users.keys.delete("key0", Expected::Any, partition).await;
            deleted.expect("the store works");
            sleep(Duration::from_millis(below(500))).await;
            let (key, value) = ("key0".to_owned(), found.value.clone());
            let put = KeyPut { key, value, partition: partition.map(str::to_owned), ..KeyPut::default() };
            users.keys.put(put).await.expect("the store works").expect("without a condition");
            users.scene.store.set_namespace_whole(HOME, true);
        };
        join(back, async { compactor.round().await.expect("works") }).await;
        assert_eq!(node.state().await, ShelfState::Draining, "{round}");
        sleep(3 * SECOND).await;
    }
}

/// The look that decides must notice a key that is away when it begins and comes back within it, also
/// if all namespaces were asked a moment before. Nobody can notice what begins and ends within a look.
#[compio_sim::test]
async fn test_the_last_look_at_a_volume_notices_a_short_loss() {
    let (users, _) = old_values(3, 4).await;
    // It takes a while to look at these, which come after the other one
    for index in 1..4 {
        users.delete(&format!("key{index}")).await;
    }
    let partition = owner_of("key0", HOME).partition;
    let value = users.get("key0").await.expect("it is there").value;
    let (store, keys) = (users.scene.store.clone(), users.keys.clone());
    let back = Rc::new(async move || {
        let (key, value) = ("key0".to_owned(), value.clone());
        let put = KeyPut { key, value, partition: partition.map(str::to_owned), ..KeyPut::default() };
        store.set_namespace_whole(HOME, true);
        keys.put(put).await.expect("the store works").expect("without a condition");
    });
    // The key goes once the round has asked all namespaces, and comes back in the first look
    let next = Rc::new(Cell::new(""));
    let after = {
        let (next, back, store, keys) =
            (next.clone(), back.clone(), users.scene.store.clone(), users.keys.clone());
        Hook::new(move |call, _| {
            if call == next.get() {
                let is_first = call == "volume_list";
                next.set(if is_first { "chunk_list" } else { "" });
                let (back, store, keys) = (back.clone(), store.clone(), keys.clone());
                let change = async move {
                    if is_first {
                        store.set_namespace_whole(HOME, false);
                        let deleted = keys.delete("key0", Expected::Any, partition).await;
                        deleted.expect("the store works");
                    } else {
                        // While it goes on to the chunks that come after those of the key
                        sleep(Duration::from_micros(below(1000))).await;
                        back().await;
                    }
                };
                spawn(change).detach();
            }
            Duration::ZERO
        })
    };
    let nodes = RemoteNodes { after, ..users.scene.client.nodes.clone() };
    // Nothing moves, or the record of the piece could go in two losses that nobody notices
    let options = CompactorOptions { max_used: 0.0, max_difference: 1.0, ..quick() };
    let (_, compactor) = users.scene.compactor_with(options, nodes);
    for _ in 0..40 {
        // Nobody notices it in the first look
        users.keys.delete("key0", Expected::Any, partition).await.expect("the store works");
        compactor.round().await.expect("works");
        back().await;
        sleep(21 * SECOND).await;
        next.set("volume_list");
        compactor.round().await.expect("works");
        assert_eq!(next.get(), "", "nothing was looked at");
        back().await;
        users.check(3).await;
        assert_eq!(users.records().await, 0, "something has moved");
        // Whatever it has found now is forgotten until it looks again
        sleep(31 * SECOND).await;
    }
}

#[compio_sim::test]
async fn test_a_bad_copy_of_a_value_is_found_by_the_comparison() {
    let users = Users::new(5).await;
    for index in 0..10 {
        users.put(&format!("key{index}")).await;
    }
    users.close().await;
    let bad = users.chunks("key3").await[0].offsets[1];
    let node = users.scene.nodes().iter().find(|node| node.shelf_id() == bad.shelf).expect("is there");
    node.rot_at(bad.volume, bad.position + 20).await;
    // Nothing else finds it
    let never = 1_000_000 * SECOND;
    let comparing = CompactorOptions { check_interval: never, look_again: never, min_age: never, ..quick() };
    let (_, compactor) = users.scene.compactor(comparing, 0.0);
    rounds(&compactor, 60).await;
    let chunks = users.chunks("key3").await;
    assert!(chunks.iter().all(|chunk| !chunk.offsets.contains(&bad)), "{chunks:?}");
    users.check(3).await;
}

#[test]
fn test_no_value_is_lost_whatever_happens() {
    long("values::test_no_value_is_lost_whatever_happens", no_value_is_lost_whatever_happens);
}

async fn no_value_is_lost_whatever_happens() {
    let users = Users::new(8).await;
    let compactors = users.scene.spawn_compactors(quick(), 0.02);
    let write = async {
        for turn in 0..400 {
            let key = format!("key{}", below(40));
            let is_there = users.expected.borrow().contains_key(&key);
            match below(10) {
                0..6 => users.put(&key).await,
                6..8 if is_there => users.delete(&key).await,
                8 if is_there => {
                    let to = format!("other{turn}");
                    users.hand_over(&key, &to).await;
                }
                _ => sleep(SECOND * below(30) as u32).await,
            }
            sleep(SECOND * below(15) as u32).await;
        }
    };
    let lose = async {
        for _ in 0..20 {
            sleep(SECOND * below(150) as u32).await;
            let node = &users.scene.nodes()[below(8) as usize];
            node.kill();
            sleep(SECOND * below(90) as u32).await;
            node.start().await;
        }
    };
    join(write, lose).await;
    users.close().await;
    drop(compactors);
    let (_, compactor) = users.scene.compactor(quick(), 0.0);
    rounds(&compactor, 1200).await;
    let used = users.check(3).await;
    // All that is older is used, or parity of that
    let left = users.volumes().await.len();
    assert!(left <= 3 * used.len() + 20, "{left} volumes are left, and {} are used", used.len());
}

/// Its data goes like that of deleted keys, but not what a key of another namespace has as well.
#[compio_sim::test]
async fn test_the_data_of_a_namespace_that_was_given_up_goes() {
    let (users, compactor) = old_values(8, 24).await;
    rounds(&compactor, 200).await;
    // Another namespace has some of the pieces, too
    let namespace = MemoryNamespace::new(KeyOrder::Hierarchical);
    users.scene.store.add_namespace(AWAY, namespace.clone());
    let (others, mut shared) = (namespace.connect("others"), Vec::new());
    for key in ["key0", "key1", "key2"] {
        let piece = users.expected.borrow()[key].0;
        users.write_record(key, piece, &users.chunks(key).await, &[HOME, AWAY]).await;
        let value = users.get(key).await.expect("it is there").value;
        let partition = owner_of(key, piece).partition.map(str::to_owned);
        let put = KeyPut { key: key.to_owned(), value, partition, ..KeyPut::default() };
        others.put(put).await.expect("the store works").expect("without a condition");
        shared.push(piece);
    }
    let store = users.scene.store.connect();
    // Its record is only gone at first, which could be a loss
    users.scene.store.forget_namespace(HOME);
    let volumes = users.volumes().await;
    let numbers = rounds(&compactor, 300).await;
    assert_eq!(sum(&numbers, |round| round.volumes_freed), 0);
    assert!(volumes.is_subset(&users.volumes().await));

    let given_up = format!("namespace-gone:{HOME}");
    store.record_put(&given_up, Vec::new(), None).await.expect("the store works").expect("it is new");
    // Also in a process that has begun since
    drop(compactor);
    let (_, compactor) = users.scene.compactor(quick(), 0.0);
    rounds(&compactor, 900).await;
    assert_eq!(users.records().await, shared.len());
    for piece in shared {
        let found = users.scene.client.catalog.piece_find(piece).await.expect("the store works");
        for Chunk { length, crc32c, offsets } in
            found.expect("a key has it").record.extents.into_iter().map(|extent| extent.chunk)
        {
            for offset in offsets {
                let read = Nodes::chunk_read(&users.scene.client.nodes, offset, crc32c).await;
                assert_eq!(read.expect("the copy is there").len() as u64, length);
            }
        }
    }

    // Once that one is given up as well, nothing is left. Only a closed volume can go
    users.close().await;
    users.scene.store.forget_namespace(AWAY);
    let given_up = format!("namespace-gone:{AWAY}");
    store.record_put(&given_up, Vec::new(), None).await.expect("the store works").expect("it is new");
    rounds(&compactor, 1200).await;
    assert_eq!((users.records().await, users.volumes().await.len()), (0, 0));
}
