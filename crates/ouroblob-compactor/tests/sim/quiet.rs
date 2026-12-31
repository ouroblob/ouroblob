//! Things that take long, and those that must come to an end.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Condition;
use ouroblob_catalog::NewObject;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::Nodes;

use crate::client::BUCKET;
use crate::group::old_objects;
use crate::group::rounds;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::long;
use crate::scene::options;

/// Writes many small objects, and returns how many bytes are moved in each turn, in which
/// all data gets old.
async fn moves(nodes: usize, size: usize, count: usize, options: CompactorOptions) -> Vec<u64> {
    let scene = Scene::new(nodes as u64).await;
    let catalog = &scene.client.catalog;
    let bucket = catalog.bucket_get(BUCKET, ouroblob_catalog::Read::Fresh).await.expect("works");
    let bucket = bucket.expect("it is there").id;
    let data = Bytes::from(vec![1; size]);
    for index in 0..count {
        let name = format!("object{index:05}");
        let owner = ChunkOwner::object(bucket, &name).expect("the name is fine");
        let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
        let mut offsets = Vec::new();
        for step in 0..3 {
            let node = scene.nodes()[(index + step) % nodes].id;
            offsets.push(
                scene
                    .client
                    .nodes
                    .chunk_write(node, owner.clone(), data.clone(), false)
                    .await
                    .expect("works"),
            );
        }
        let chunks = vec![Chunk { length: size as u64, crc32c: crc32c::crc32c(&data), offsets }];
        let object = NewObject { size: size as u64, chunks, ..NewObject::default() };
        catalog.object_commit(BUCKET, &name, object, Condition::None).await.expect("works");
    }
    let (_, compactor) = scene.compactor(options, 0.0);
    let mut moved = Vec::new();
    for _ in 0..8 {
        for node in scene.nodes() {
            node.close().await;
        }
        moved.push(rounds(&compactor, 100).await.iter().map(|numbers| numbers.bytes_moved).sum());
    }
    moved
}

#[compio_sim::test]
async fn test_small_objects_come_to_rest_as_copies() {
    let moved = moves(4, 200, 60, options()).await;
    assert_eq!(moved[5..], [0; 3], "{moved:?}");
}

#[compio_sim::test]
async fn test_small_objects_come_to_rest_in_groups() {
    let options = CompactorOptions { group_volume: 8 << 10, ..options() };
    let moved = moves(8, 60, 800, options).await;
    assert!(moved[0] > 0);
    assert_eq!(moved[5..], [0; 3], "{moved:?}");
}

/// A node gives up on a volume that gets no chunk for a minute.
async fn never_waits_long() {
    let scene = old_objects(200).await;
    let (last, longest) = (RefCell::new(BTreeMap::new()), Rc::new(Cell::new(Duration::ZERO)));
    let noted = longest.clone();
    let after = Hook::new(move |call, shelf| {
        let mut last = last.borrow_mut();
        let before = match call {
            "chunk" => last.insert(shelf, Instant::now()),
            "data_close" => last.remove(&shelf),
            _ => None,
        };
        noted.set(noted.get().max(before.map_or(Duration::ZERO, |before| before.elapsed())));
        Duration::ZERO
    });
    // As slow for small volumes as 100 MiB per second is for large ones
    let options = CompactorOptions {
        max_rate: 25 << 10,
        repair_rate: 25 << 10,
        max_write_time: 3000 * SECOND,
        min_age: 6000 * SECOND,
        look_again: 21_600 * SECOND,
        ..options()
    };
    sleep(options.min_age).await;
    let (_, compactor) = scene.compactor_with(options, RemoteNodes { after, ..scene.client.nodes.clone() });
    let mut made = 0;
    for _ in 0..2 {
        made += compactor.round().await.expect("works").groups_made;
    }
    assert!(made > 0 && longest.get() < 60 * SECOND, "{made} groups, {:?}", longest.get());
}

#[test]
fn test_a_volume_never_waits_long_for_its_next_chunk() {
    long("never_waits_long", never_waits_long);
}
