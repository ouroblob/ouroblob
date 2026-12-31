//! Nodes that confirm chunks before they are on disk, and lose their power.
#![cfg(compio_sim)]

use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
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
use ouroblob_integration::trust;
use ouroblob_meta::Cluster;
use ouroblob_meta::MemoryMeta;
use ouroblob_metrics::Page;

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
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust());
    let mut abandoned = 0;
    for (shelf, _) in meta.shelf_list().await.expect("the store works") {
        let volumes = nodes.volume_list(shelf).await.expect("the node works");
        abandoned += volumes.volumes.iter().filter(|volume| volume.is_abandoned).count();
    }
    assert!(abandoned > 0);
    assert!(missing(&nodes, &all_chunks(&scene).await).await > 0, "nothing was lost");

    let options = CompactorOptions { settle_time: Duration::ZERO, ..CompactorOptions::default() };
    let catalog = MemoryCatalog::new(meta.clone());
    let compactor =
        Compactor::new(catalog, meta.clone(), GrpcNodes::new(meta.clone()).with_trust(trust()), options);
    let compactor = compactor.expect("the times are right");
    let numbers = compactor.round().await.expect("works");
    assert!(numbers.copies_made > 0, "{numbers}");
    let mut page = Page::default();
    compactor.metrics(&mut page);
    let (page, line) =
        (page.into_text(), format!("ouroblob_compactor_copies_made_total {}\n", numbers.copies_made));
    assert!(page.contains(&line), "{line} is not in\n{page}");
    // Others can see that nothing is missing any more
    let stats = meta.compactor_stats().await.expect("works").expect("it has looked at all");
    assert!(stats.checked_ms > 0);
    assert_eq!((stats.chunks_short, stats.chunks_failed, stats.records_unread), (0, 0, 0));
    let chunks = all_chunks(&scene).await;
    assert_eq!(missing(&nodes, &chunks).await, 0);
    assert!(chunks.iter().all(|chunk| chunk.offsets.len() == 3));
    scene.check().await;
}

#[compio_sim::test]
async fn test_what_the_compactor_writes_is_on_disk() {
    let scene = ObjectScene::start_with(1, 1, false).await;
    for turn in 0..3 {
        let nodes = GrpcNodes::new(scene.store.connect()).with_trust(trust());
        let data = Bytes::from(vec![turn; 100_000]);
        let owner = Bytes::from_static(b"anybody");
        let offset = nodes.chunk_write(scene.nodes[0].id(), owner, data.clone(), false).await.expect("works");
        cut_power(&scene, 0).await;
        // Without the connections that are broken now
        let nodes = GrpcNodes::new(scene.store.connect()).with_trust(trust());
        let read = nodes.chunk_read(offset, crc32c::crc32c(&data)).await;
        assert_eq!(read.expect("it is there"), data);
    }
}

/// The disks of a node can't read some volumes any more, which were closed long ago.
async fn unreadable() {
    let scene = ObjectScene::start_with(4, 3, true).await;
    for _ in 0..20 {
        scene.write(Content { seed: 1, size: 20_000 }).await.expect("the nodes work");
    }
    // The nodes close their volumes after an hour
    sleep(Duration::from_secs(3800)).await;
    let node = &scene.nodes[0];
    let meta = scene.store.connect();
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust());
    let shelves = meta.shelf_list().await.expect("the store works").into_iter();
    let shelves: Vec<_> = shelves.filter(|(_, owner)| *owner == node.id()).map(|(shelf, _)| shelf).collect();
    let unreadable = async |nodes: &GrpcNodes<MemoryMeta>| {
        let mut unreadable = Vec::new();
        for shelf in &shelves {
            let volumes = nodes.volume_list(*shelf).await.expect("the node works").volumes.into_iter();
            unreadable.extend(volumes.filter(|volume| volume.is_abandoned && volume.closed_ms.is_none()));
        }
        unreadable
    };
    assert_eq!(unreadable(&nodes).await, []);

    // An error for whoever reads the footer
    let disk = Disk::from_machine(node.machine());
    let reads = OpFilter::any().under("/ouroblob").kinds([DiskOp::Read]);
    disk.fail_at(1, 5, reads);
    assert_eq!(unreadable(&nodes).await.len(), 1);
    disk.stop_failing();
    assert_eq!(unreadable(&nodes).await, []);

    // All headers are damaged for good
    node.cut_power();
    let mut image = disk.snapshot();
    let files = image.list().into_iter().filter(|path| path.extension().is_some_and(|end| end == "vol"));
    files.collect::<Vec<_>>().iter().for_each(|file| image.corrupt(file, 0..64));
    disk.boot(&image);
    node.restart();
    sleep(Duration::from_secs(5)).await;
    scene.until_ready().await;
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust());
    let lost = unreadable(&nodes).await;
    assert!(!lost.is_empty() && missing(&nodes, &all_chunks(&scene).await).await > 0);

    let options = CompactorOptions { settle_time: Duration::ZERO, ..CompactorOptions::default() };
    let catalog = MemoryCatalog::new(meta.clone());
    let compactor = Compactor::new(catalog, meta.clone(), GrpcNodes::new(meta).with_trust(trust()), options);
    let numbers = compactor.expect("the times are right").round().await.expect("works");
    assert!(numbers.copies_made > 0 && numbers.problems >= lost.len() as u64, "{numbers}");
    let chunks = all_chunks(&scene).await;
    assert!(chunks.iter().all(|chunk| chunk.offsets.len() == 3));
    assert_eq!(missing(&nodes, &chunks).await, 0);
    // Nobody can tell whether something in them is used
    assert_eq!(unreadable(&nodes).await, lost);
}

#[test]
fn test_what_a_node_can_not_read_is_copied_again() {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run("unreadable", unreadable);
}
