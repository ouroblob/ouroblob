//! Nodes that confirm chunks before they are on disk, and lose their power.
#![cfg(compio_sim)]

use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::Read;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_compactor::Nodes;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_meta::Cluster;
use ouroblob_meta::MemoryMeta;

/// Cuts the power of a node, and starts it again.
async fn cut_power(scene: &ObjectScene, index: usize) {
    let node = &scene.nodes[index];
    node.cut_power();
    node.end_session();
    node.restart();
    sleep(Duration::from_secs(5)).await;
    scene.until_ready().await;
}

async fn all_chunks(scene: &ObjectScene) -> Vec<Chunk> {
    let catalog = MemoryCatalog::new(scene.store.connect());
    let mut chunks = Vec::new();
    for object in catalog.object_list(BUCKET, "", "", "", 1000).await.expect("works").objects {
        let object = catalog.object_get(BUCKET, &object.0, Read::Fresh).await.expect("works");
        match object.expect("nobody deletes it").contents {
            ouroblob_catalog::Contents::Chunks(new) => chunks.extend(new),
            ouroblob_catalog::Contents::Parts { upload, parts } => {
                for part in parts {
                    let part = catalog.part_get(upload, &part, Read::Fresh).await.expect("works");
                    chunks.extend(part.expect("it is there").part.chunks);
                }
            }
        }
    }
    chunks
}

/// Returns how many copies aren't there that records list.
async fn missing(nodes: &GrpcNodes<MemoryMeta>, chunks: &[Chunk]) -> usize {
    let mut missing = 0;
    for chunk in chunks {
        for offset in &chunk.offsets {
            missing += usize::from(nodes.chunk_read(*offset, chunk.crc32c).await.is_err());
        }
    }
    missing
}

#[compio_sim::test]
async fn test_what_a_node_loses_with_its_power_is_copied_again() {
    let scene = ObjectScene::start_with(4, 3, false).await;
    for _ in 0..20 {
        scene.write(Content { seed: 1, size: 20_000 }).await.expect("the nodes work");
    }
    cut_power(&scene, 0).await;
    let meta = scene.store.connect();
    let nodes = GrpcNodes::new(meta.clone());
    let mut abandoned = 0;
    for (shelf, _) in meta.shelf_list().await.expect("the store works") {
        let volumes = nodes.volume_list(shelf).await.expect("the node works");
        abandoned += volumes.iter().filter(|volume| volume.is_abandoned).count();
    }
    assert!(abandoned > 0);
    assert!(missing(&nodes, &all_chunks(&scene).await).await > 0, "nothing was lost");

    let options = CompactorOptions { settle_time: Duration::ZERO, ..CompactorOptions::default() };
    let catalog = MemoryCatalog::new(meta.clone());
    let compactor = Compactor::new(catalog, meta.clone(), GrpcNodes::new(meta), options);
    let numbers = compactor.expect("the times are right").round().await.expect("works");
    assert!(numbers.copies_made > 0, "{numbers}");
    let chunks = all_chunks(&scene).await;
    assert_eq!(missing(&nodes, &chunks).await, 0);
    assert!(chunks.iter().all(|chunk| chunk.offsets.len() == 3));
    scene.check().await;
}

#[compio_sim::test]
async fn test_what_the_compactor_writes_is_on_disk() {
    let scene = ObjectScene::start_with(1, 1, false).await;
    for turn in 0..3 {
        let nodes = GrpcNodes::new(scene.store.connect());
        let data = Bytes::from(vec![turn; 100_000]);
        let owner = Bytes::from_static(b"anybody");
        let offset = nodes.chunk_write(scene.nodes[0].id(), owner, data.clone()).await.expect("works");
        cut_power(&scene, 0).await;
        // Without the connections that are broken now
        let nodes = GrpcNodes::new(scene.store.connect());
        let read = nodes.chunk_read(offset, crc32c::crc32c(&data)).await;
        assert_eq!(read.expect("it is there"), data);
    }
}
