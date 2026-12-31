//! Nodes that confirm chunks before they are on disk, and lose their power.
#![cfg(compio_sim)]

use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::rand::below;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::Read;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_compactor::Nodes;
use ouroblob_compactor::VolumeKind;
use ouroblob_compactor::VolumeWriter;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::trust;
use ouroblob_meta::Cluster;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::ShelfStatus;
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

/// After how long the compactor asks again whether a node can read its volumes.
const LATER: Duration = Duration::from_secs(660);

fn compactor(meta: &MemoryMeta) -> Compactor<MemoryCatalog, MemoryMeta, GrpcNodes<MemoryMeta>> {
    let options = CompactorOptions { settle_time: Duration::ZERO, ..CompactorOptions::default() };
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust());
    Compactor::new(MemoryCatalog::new(meta.clone()), meta.clone(), nodes, options)
        .expect("the times are right")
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

    let compactor = compactor(&meta);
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

    let compactor = compactor(&meta);
    // The daily check finds some of it at once, and the list of volumes the rest, once it was the
    // same some minutes later
    let first = compactor.round().await.expect("works");
    sleep(LATER).await;
    let second = compactor.round().await.expect("works");
    assert!(first.copies_made + second.copies_made > 0, "{first}; {second}");
    assert!(second.problems >= lost.len() as u64, "{second}");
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

/// A disk fails, but it stays mounted, and the system still has the ends of all volumes in memory.
async fn dead_but_remembered() {
    let scene = ObjectScene::start_with(4, 3, true).await;
    let node = &scene.nodes[0];
    let meta = scene.store.connect();
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust());
    let mut shelves = meta.shelf_list().await.expect("the store works");
    shelves.retain(|(_, owner)| *owner == node.id());
    // In the page that can't be read later
    let is_here = |chunk: &Chunk| {
        chunk
            .offsets
            .iter()
            .any(|offset| offset.position < 8192 && shelves.iter().any(|(shelf, _)| *shelf == offset.shelf))
    };
    for hour in 0.. {
        assert!(hour < 20, "the first chunks of all volumes are of objects that aren't there");
        for _ in 0..20 {
            scene.write(Content { seed: 1, size: 20_000 }).await.expect("the nodes work");
        }
        // The nodes close their volumes after an hour, and begin others
        sleep(Duration::from_secs(3800)).await;
        if all_chunks(&scene).await.iter().any(is_here) {
            break;
        }
    }

    // It has errors for a moment. That is no reason to copy all that it has
    let disk = Disk::from_machine(node.machine());
    for index in 1..=100 {
        disk.fail_at(index, 5, OpFilter::any().under("/ouroblob").kinds([DiskOp::Write]));
    }
    sleep(Duration::from_secs(100)).await;
    disk.stop_failing();
    sleep(Duration::from_secs(100)).await;
    for (shelf, _) in &shelves {
        let status = scene.store.shelf_stats(*shelf).expect("it has told that").status;
        assert_eq!(status, ShelfStatus::Failing, "{shelf} gets nothing new until somebody has looked at it");
    }
    let compactor = compactor(&meta);
    assert_eq!(compactor.round().await.expect("works").copies_made, 0);

    // Nor if nothing could be read just when the compactor has asked
    for index in 1..=2000 {
        disk.fail_at(index, 5, OpFilter::any().under("/ouroblob").kinds([DiskOp::Read]));
    }
    let numbers = compactor.round().await.expect("works");
    assert!(numbers.copies_made == 0 && numbers.problems > 0, "{numbers}");
    disk.stop_failing();
    sleep(LATER).await;
    assert_eq!(compactor.round().await.expect("works").copies_made, 0);

    // Now nothing of it can be read any more but what is in memory
    for file in disk.snapshot().list() {
        if file.extension().is_some_and(|end| end == "vol") {
            disk.latent_error(file, 4096, 4096).expect("it is there");
        }
    }
    let chunks = all_chunks(&scene).await;
    assert!(missing(&nodes, &chunks).await > 0);
    // It only looks every hour
    sleep(6 * LATER).await;
    assert_eq!(compactor.round().await.expect("works").copies_made, 0, "it may be back in some minutes");
    sleep(LATER).await;
    let numbers = compactor.round().await.expect("works");
    assert!(numbers.copies_made > 0, "nobody notices that the disk is dead: {numbers}");
    let chunks = all_chunks(&scene).await;
    assert!(chunks.iter().all(|chunk| chunk.offsets.len() == 3));
    assert_eq!(missing(&nodes, &chunks).await, 0);
}

#[test]
fn test_what_is_on_a_dead_disk_is_copied_although_its_node_still_knows_it() {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run("dead_but_remembered", dead_but_remembered);
}

/// Nothing that is read from a disk comes any more, after it had an error. The other disk of its
/// node is dead.
async fn hanging() {
    let scene = ObjectScene::start_with(4, 3, true).await;
    let meta = scene.store.connect();
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust());
    let mut shelves = meta.shelf_list().await.expect("the store works");
    shelves.retain(|(_, owner)| *owner == scene.nodes[0].id());
    let (hangs, dead) = (shelves[0].0, shelves[1].0);
    let list = async |shelf| {
        let start = Instant::now();
        let volumes = nodes.volume_list(shelf).await.expect("the node works");
        (volumes, start.elapsed())
    };
    let is_on = async |shelf| {
        let chunks = all_chunks(&scene).await;
        chunks.iter().flat_map(|chunk| &chunk.offsets).any(|offset| offset.shelf == shelf)
    };
    for count in 0.. {
        if is_on(hangs).await && is_on(dead).await {
            break;
        }
        assert!(count < 1000, "one of the disks gets nothing");
        scene.write(Content { seed: 1, size: 20_000 }).await.expect("the nodes work");
        sleep(Duration::from_secs(40)).await;
    }
    // The nodes close their volumes after an hour
    sleep(Duration::from_secs(3800)).await;
    // More volumes than are looked at at once
    let owner = Bytes::from_static(b"nobody");
    for count in 0.. {
        if list(hangs).await.0.volumes.len() >= 30 && list(dead).await.0.volumes.len() >= 30 {
            break;
        }
        assert!(count < 300, "one of the disks gets no volumes");
        // Two at once, as they go to different disks then
        let mut volumes = Vec::new();
        for _ in 0..2 {
            let volume = nodes.volume_create(scene.nodes[0].id(), VolumeKind::Data, 1 << 20, false).await;
            volumes.push(volume.expect("has room"));
        }
        for mut volume in volumes {
            volume.chunk_write(owner.clone(), vec![1; 10_000].into()).await.expect("writes it");
            volume.close().await.expect("closes it");
        }
    }
    let disk = Disk::from_machine(scene.nodes[0].machine());
    let reads = OpFilter::any().under("/ouroblob/disk1").kinds([DiskOp::Read]);
    let before = disk.ops(&reads);
    let (volumes, _) = list(hangs).await;
    // These come from the memory of the system. A simulated disk has none
    let remembered = disk.ops(&reads) - before;
    for index in 1..=100 {
        for dir in ["/ouroblob/disk1", "/ouroblob/disk2"] {
            disk.fail_at(index, 5, OpFilter::any().under(dir).kinds([DiskOp::Write]));
        }
    }
    sleep(Duration::from_secs(100)).await;
    disk.stop_failing();
    for file in disk.snapshot().list() {
        if file.starts_with("/ouroblob/disk2") && file.extension().is_some_and(|end| end == "vol") {
            disk.latent_error(file, 4096, 4096).expect("it is there");
        }
    }

    let hour = Duration::from_secs(3600);
    (1..1000).for_each(|index| disk.pause_at(remembered + index, hour, reads.clone()));
    let (now, took) = list(hangs).await;
    assert_eq!(now, volumes, "it may go on in a moment");
    assert!((4..20).contains(&took.as_secs()), "{took:?}");
    let (now, took) = list(dead).await;
    assert!(now.volumes.iter().all(|volume| volume.is_abandoned) && took.as_secs() < 20, "{took:?}");

    // The compactor doesn't take the whole node as failed, and copies what was on the dead disk
    disk.stop_failing();
    let compactor = compactor(&meta);
    let mut copies_made = 0;
    for round in 0..8 {
        if round < 3 {
            // At any time of what it reads there. If it is the start of the list, the node is left
            // alone for a while, as before
            disk.pause_at(1 + below(2 * remembered), hour, reads.clone());
        }
        copies_made += compactor.round().await.expect("works").copies_made;
        disk.stop_failing();
        sleep(LATER).await;
    }
    assert!(copies_made > 0);
    let chunks = all_chunks(&scene).await;
    assert!(chunks.iter().all(|chunk| chunk.offsets.len() == 3));
    assert!(is_on(hangs).await, "nothing says that it is lost");
    assert!(!is_on(dead).await);
}

#[test]
fn test_a_disk_that_hangs_does_not_hold_up_the_others_of_its_node() {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run("hanging", hanging);
}
