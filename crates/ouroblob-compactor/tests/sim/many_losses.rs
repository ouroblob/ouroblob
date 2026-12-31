//! Groups stay as large as they were, however often they are written anew.

use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Condition;
use ouroblob_catalog::NewObject;
use ouroblob_catalog::Read;
use ouroblob_compactor::Nodes;

use crate::client::BUCKET;
use crate::group::groups;
use crate::group::rounds;
use crate::losses::grouped_in;
use crate::scene::Scene;

/// Loses one node after the other, each of which comes back later, and returns how many
/// groups there are after each.
async fn lose_many(scene: std::rc::Rc<Scene>, objects: u32) -> Vec<usize> {
    let (scene, compactor) = grouped_in(scene, objects).await;
    let mut counts = vec![groups(&scene).await.len()];
    for node in scene.nodes().iter().take(10) {
        node.lose();
        rounds(&compactor, 150).await;
        node.start().await;
        rounds(&compactor, 60).await;
        counts.push(groups(&scene).await.len());
    }
    scene.check(3).await;
    counts
}

#[compio_sim::test]
async fn test_groups_with_large_chunks_do_not_break_into_smaller_ones() {
    let counts = lose_many(Scene::new(12).await, 60).await;
    assert!(counts[10] <= counts[0] + 3, "{counts:?}");
}

/// About 280 of them fill a group.
#[compio_sim::test]
async fn test_groups_with_small_chunks_do_not_break_into_smaller_ones() {
    let scene = Scene::new(12).await;
    let bucket = scene.client.catalog.bucket_get(BUCKET, Read::Fresh).await.expect("works");
    let bucket = bucket.expect("it is there").id;
    let data = Bytes::from(vec![1; 900]);
    for index in 0..1500 {
        let name = format!("object{index:05}");
        let owner = ChunkOwner::object(bucket, &name).expect("a good name");
        let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
        let mut offsets = Vec::new();
        for step in 0..3 {
            let node = scene.nodes()[(index + step) % 12].id;
            let written = scene.client.nodes.chunk_write(node, owner.clone(), data.clone(), false).await;
            offsets.push(written.expect("the node works"));
        }
        let chunks = vec![Chunk { length: 900, crc32c: crc32c::crc32c(&data), offsets }];
        let object = NewObject { size: 900, chunks, ..NewObject::default() };
        let written = scene.client.catalog.object_commit(BUCKET, &name, object, Condition::None).await;
        written.expect("the store works");
    }
    let counts = lose_many(scene, 0).await;
    assert!(counts[10] <= 2 * counts[0], "{counts:?}");
}
