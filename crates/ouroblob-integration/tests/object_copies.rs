//! Objects that are written while a node hangs. Two copies are enough, and the last one
//! comes later.
#![cfg(compio_sim)]

use std::collections::BTreeMap;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskFaults;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::net;
use compio_sim::net::Group;
use compio_sim::rand::below;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use ouroblob::objects::BufferBudget;
use ouroblob::objects::Client;
use ouroblob::objects::Error;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Checks;
use ouroblob_catalog::Contents;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::Read;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::CopyState;
use ouroblob_compactor::ExpectedCopy;
use ouroblob_compactor::GrpcNodes;
use ouroblob_compactor::Nodes;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::StorageNode;
use ouroblob_integration::trust;
use ouroblob_metrics::Page;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

const MIB: u64 = 1 << 20;
/// Longer than small objects take, and less than it takes until a node counts as late.
const SOON: Duration = Duration::from_millis(500);

type MemoryClient = Client<MemoryCatalog, ouroblob_meta::MemoryMeta>;

/// Writes an object, which a node that hangs must not slow down, and reads it at once.
async fn write(client: &MemoryClient, name: &str, size: u64) {
    write_within(client, name, size, SOON + Duration::from_millis(size / MIB * 20)).await;
}

async fn write_within(client: &MemoryClient, name: &str, size: u64, limit: Duration) {
    let content = Content { seed: size, size };
    let start = Instant::now();
    let writer = client.object_writer(BUCKET, name, WriterOptions::default()).await;
    let mut writer = writer.expect("the store works");
    for piece in content.pieces(0..size) {
        writer.write(piece).await.expect("two nodes work");
    }
    writer.close("etag", None).await.expect("two nodes work");
    assert!(start.elapsed() < limit, "{name} took {:?}", start.elapsed());
    let reader = client.object_reader(BUCKET, name, ReaderOptions::default()).await.expect("it is there");
    content.check(reader, 0..size).await.expect("a copy can be read");
}

/// Returns how many copies each chunk of an object has.
async fn copies(scene: &ObjectScene, name: &str) -> Vec<usize> {
    let catalog = MemoryCatalog::new(scene.store.connect());
    let object = catalog.object_get(BUCKET, name, Read::Fresh).await.expect("works").expect("is there");
    let Contents::Chunks(chunks) = object.contents else { panic!("it has parts") };
    chunks.iter().map(|chunk| chunk.offsets.len()).collect()
}

/// Starts nodes, writes an object so that the client is connected, and lets one of them
/// hang.
async fn start(nodes: u64) -> ObjectScene {
    let scene = ObjectScene::start(nodes, 3).await;
    for number in 0..5 {
        write(&scene.client, &format!("first{number}"), 1000).await;
        write(&scene.client, &format!("larger{number}"), 100_000).await;
    }
    scene.client.until_copied().await;
    assert_eq!(copies(&scene, "first0").await, [3]);
    let machine = scene.nodes[below(nodes) as usize].machine();
    net::partition(Group::outside(), machine);
    scene
}

#[compio_sim::test]
async fn test_a_copy_that_comes_late_is_added() {
    let scene = start(3).await;
    for name in ["a", "b"] {
        write(&scene.client, name, 1 + below(9 * MIB)).await;
        assert!(copies(&scene, name).await.contains(&2));
    }
    // Nobody waits for the copy of one that is gone
    scene.client.object_delete(BUCKET, "b", None).await.expect("the store works");
    write(&scene.client, "b", 0).await;
    compio::time::sleep(Duration::from_millis(below(5000))).await;
    net::heal_all();
    scene.client.until_copied().await;
    assert!(copies(&scene, "a").await.iter().all(|copies| *copies == 3));
    assert!(copies(&scene, "b").await.is_empty());
    assert_eq!(scene.client.object_head(BUCKET, "b").await.expect("it is there").size, 0);
}

#[compio_sim::test]
async fn test_another_node_takes_the_place_of_one_that_hangs() {
    let scene = start(4).await;
    let names: Vec<_> = (0..10).map(|number| format!("a{number}")).collect();
    for name in &names {
        write(&scene.client, name, 1 + below(9 * MIB)).await;
    }
    scene.client.until_copied().await;
    for name in &names {
        assert!(copies(&scene, name).await.iter().all(|copies| *copies == 3), "{name}");
    }
}

#[compio_sim::test]
async fn test_the_compactor_makes_the_copies_that_never_come() {
    let scene = start(3).await;
    let budget = BufferBudget::new(16 * MIB);
    let client = scene.client.clone().with_buffers(budget.clone());
    // What the node that hangs still should get doesn't pile up. While it uses up the memory,
    // the client waits, until the node has done nothing for 10 seconds
    write_within(&client, "large", 50 * MIB, Duration::from_secs(13)).await;
    assert!(budget.used() < 32 * MIB, "{}", budget.used());
    for number in 0..20 {
        write(&client, &format!("a{number}"), 1000).await;
    }
    client.until_copied().await;
    assert_eq!(budget.used(), 0);
    assert_eq!(copies(&scene, "a0").await, [2]);

    net::heal_all();
    let meta = scene.store.connect();
    let options = CompactorOptions { settle_time: Duration::ZERO, ..CompactorOptions::default() };
    let catalog = MemoryCatalog::new(meta.clone());
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust());
    let compactor = Compactor::new(catalog, meta.clone(), nodes, options);
    compactor.expect("the times are right").round().await.expect("works");
    assert_eq!(copies(&scene, "a0").await, [3]);
    assert!(copies(&scene, "large").await.iter().all(|copies| *copies == 3));
    // The nodes have compared them with the catalog, too
    let checks = MemoryCatalog::new(meta).check_list().await.expect("works");
    assert!(checks.values().map(|check| check.compared).sum::<u64>() >= 3 * 20);
    for check in checks.values() {
        assert_eq!((check.skipped, check.damaged, check.other, check.missing), (0, 0, 0, 0), "{check:?}");
    }
}

#[compio_sim::test]
async fn test_all_wait_for_their_turn_when_the_disks_are_slow() {
    const SIZE: u64 = 8 * MIB;
    let scene = ObjectScene::start(4, 3).await;
    // So that all have a volume already: a new one takes many steps. Small ones
    // have a connection of their own, and with it other slots
    for number in 0..10 {
        write(&scene.client, &format!("first{number}"), 1000).await;
        write(&scene.client, &format!("larger{number}"), 100_000).await;
    }
    for node in &scene.nodes {
        // Two of these objects take 6 seconds, as they are written and then synced
        Disk::from_machine(node.machine()).set_faults(DiskFaults::new().slow(1.0, Duration::from_secs(3)));
    }
    let data = Bytes::from(vec![7; SIZE as usize]);
    let start = Instant::now();
    let writes = (0..10).map(async |number| {
        let name = format!("a{number}");
        loop {
            let asked = Instant::now();
            let writer = scene.client.object_writer(BUCKET, &name, WriterOptions::default()).await;
            let mut writer = writer.expect("the store works");
            match writer.write(data.clone()).await {
                // One of the last may wait for so long that it has to ask again
                Err(Error::Busy) if asked.elapsed() >= Duration::from_secs(20) => {}
                written => {
                    written.expect("it is not stored yet");
                    writer.close("etag", None).await.expect("slow nodes store it, too");
                    return;
                }
            }
        }
    });
    join_all(writes).await;
    // So the last ones have waited for longer than a node may be silent
    assert!(start.elapsed() > Duration::from_secs(11), "it took {:?}", start.elapsed());
    scene.client.until_copied().await;
    for number in 0..10 {
        assert_eq!(copies(&scene, &format!("a{number}")).await, [3]);
    }
}

#[compio_sim::test]
async fn test_one_slow_disk_costs_no_copies() {
    // With a fourth node, that one may take the place of the slow one
    for nodes in [3, 4] {
        let scene = ObjectScene::start(nodes, 3).await;
        for number in 0..10 {
            write(&scene.client, &format!("first{number}"), 1000).await;
            write(&scene.client, &format!("larger{number}"), 100_000).await;
        }
        scene.client.until_copied().await;
        let slow = DiskFaults::new().slow(1.0, Duration::from_secs(3));
        Disk::from_machine(scene.nodes[0].machine()).set_faults(slow);
        // Many more than it may be late with until it would count as silent
        for number in 0..40 {
            let size = if number % 10 == 0 { 8 * MIB } else { 1000 };
            write(&scene.client, &format!("a{number}"), size).await;
        }
        scene.client.until_copied().await;
        for number in 0..40 {
            let copies = copies(&scene, &format!("a{number}")).await;
            assert_eq!(copies, [3], "a{number} of {nodes} nodes");
        }
    }
}

/// A large chunk waits behind far more small ones than there were when it was sent, and some come
/// after it.
#[compio_sim::test]
async fn test_many_small_chunks_before_a_large_one_cost_no_copies() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene.client, "first", 1000).await;
    write(&scene.client, "larger", 100_000).await;
    scene.client.until_copied().await;
    // Two batches, each written and synced, can take longer than a node may be silent, but not one of
    // them, also if the volume is flushed meanwhile
    let slow = DiskFaults::new().slow(1.0, Duration::from_millis(3200));
    Disk::from_machine(scene.nodes[0].machine()).set_faults(slow);
    let small = async |name: &'static str| {
        let write = async |number: u64| {
            compio::time::sleep(Duration::from_millis(number * 5)).await;
            write(&scene.client, &format!("{name}{number}"), 1000).await;
        };
        join_all((0..100).map(write)).await;
    };
    small("before").await;
    join(write(&scene.client, "large", 8 * MIB), small("beside")).await;
    scene.client.until_copied().await;
    assert_eq!(copies(&scene, "large").await, [3]);
    for number in 0..100 {
        for name in ["before", "beside"] {
            assert_eq!(copies(&scene, &format!("{name}{number}")).await, [3], "{name}{number}");
        }
    }
}

/// Returns a client, a node that stores its small chunks and its larger ones in different volumes,
/// and the files of the two there, by the names with which they were made. Each connection has a slot of its own there, but only by chance.
async fn with_two_volumes(scene: &ObjectScene) -> (MemoryClient, &StorageNode, [String; 2]) {
    let catalog = MemoryCatalog::new(scene.store.connect());
    let first = async |name| {
        let object = catalog.object_get(BUCKET, name, Read::Fresh).await.expect("works").expect("is there");
        let Contents::Chunks(chunks) = object.contents else { panic!("it has parts") };
        chunks[0].offsets.clone()
    };
    for _ in 0..100 {
        let meta = scene.store.connect();
        let client = Client::new(MemoryCatalog::new(meta.clone()), meta, "a").with_trust(trust());
        write(&client, "small", 1000).await;
        write(&client, "larger", 100_000).await;
        client.until_copied().await;
        let (small, larger) = (first("small").await, first("larger").await);
        for (index, node) in scene.nodes.iter().enumerate() {
            // A node gives its disks their ids in the order of their names
            let shelves = (1..=2 * scene.nodes.len() as u64).map(ShelfId::new);
            let shelves: Vec<_> =
                shelves.filter(|shelf| scene.store.shelf_owner(*shelf) == Some(node.id())).collect();
            let file = |offsets: &[Offset]| {
                let here = offsets.iter().find_map(|offset| {
                    Some((shelves.iter().position(|shelf| *shelf == offset.shelf)?, offset.volume.get()))
                });
                here.map(|(disk, volume)| format!("/ouroblob/disk{}/volumes/{volume}.vol.new", disk + 1))
            };
            if let (Some(small), Some(larger)) = (file(&small), file(&larger))
                && small != larger
            {
                return (client, &scene.nodes[index], [small, larger]);
            }
        }
    }
    panic!("all chunks of a client are always in the same volume");
}

/// Lets all writes to a file of a node hang.
fn hang(node: &StorageNode, file: &str) {
    let writes = OpFilter::any().under(file).kinds([DiskOp::Write]);
    let disk = Disk::from_machine(node.machine());
    (1..1000).for_each(|n| disk.pause_at(n, Duration::from_secs(1000), writes.clone()));
}

/// Nobody waits for it without end, and it doesn't keep the memory of a writer.
#[compio_sim::test]
async fn test_a_node_that_only_stores_small_chunks_is_given_up() {
    let scene = ObjectScene::start(3, 3).await;
    let (small_client, node, [_, larger]) = with_two_volumes(&scene).await;
    hang(node, &larger);
    let small = async {
        for number in 0..u64::MAX {
            write(&small_client, &format!("a{number}"), 1000).await;
            compio::time::sleep(Duration::from_millis(below(1000))).await;
        }
    };
    let large = async {
        // With enough memory, the last copy has a minute
        let budget = BufferBudget::new(64 * MIB);
        let client = small_client.clone().with_buffers(budget.clone());
        write(&client, "large", 8 * MIB).await;
        compio::time::sleep(Duration::from_secs(63)).await;
        assert_eq!(budget.used(), 0, "it waits for too long");
        assert_eq!(copies(&scene, "large").await, [2], "the node doesn't hang");
        // And without, as long as a node may do nothing
        let budget = BufferBudget::new(16 * MIB);
        let client = small_client.clone().with_buffers(budget.clone());
        write_within(&client, "larger", 50 * MIB, Duration::from_secs(25)).await;
        compio::time::sleep(Duration::from_secs(63)).await;
        assert_eq!(budget.used(), 0, "it keeps the memory");
    };
    let first = select(Box::pin(large), Box::pin(small)).await;
    assert!(matches!(first, Either::Left(_)), "the small ones never end");
}

/// A small object needs a node whose other disk goes on with large ones. That doesn't make the client
/// wait for longer.
#[compio_sim::test]
async fn test_a_small_write_fails_soon_when_one_of_two_disks_hangs() {
    let scene = ObjectScene::start(3, 3).await;
    let (client, node, [small, _]) = with_two_volumes(&scene).await;
    hang(node, &small);
    let other = scene.nodes.iter().find(|other| other.id() != node.id()).expect("there are three");
    net::partition(Group::outside(), other.machine());
    let large = async {
        for number in 0..u64::MAX {
            let writer = client.object_writer(BUCKET, &format!("a{number}"), WriterOptions::default()).await;
            let mut writer = writer.expect("the store works");
            _ = writer.write(Bytes::from(vec![7; 100_000])).await;
            _ = writer.close("etag", None).await;
            compio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    let small = async {
        let start = Instant::now();
        let writer = client.object_writer(BUCKET, "b", WriterOptions::default()).await;
        let mut writer = writer.expect("the store works");
        writer.write(Bytes::from_static(b"small")).await.expect("it is not stored yet");
        let error = writer.close("etag", None).await.expect_err("one node is not enough");
        assert!(matches!(error, Error::NotStored { .. }), "{error}");
        assert!(start.elapsed() < Duration::from_secs(13), "it took {:?}", start.elapsed());
    };
    let first = select(Box::pin(small), Box::pin(large)).await;
    assert!(matches!(first, Either::Left(_)), "the large ones never end");
}

#[compio_sim::test]
async fn test_a_write_fails_soon_when_two_nodes_hang() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene.client, "first", 1000).await;
    write(&scene.client, "larger", 100_000).await;
    for node in &scene.nodes[..2] {
        net::partition(Group::outside(), node.machine());
    }
    let start = Instant::now();
    let writer = scene.client.object_writer(BUCKET, "a", WriterOptions::default()).await;
    let mut writer = writer.expect("the store works");
    writer.write(Bytes::from_static(b"a")).await.expect("it is not stored yet");
    let error = writer.close("etag", None).await.expect_err("one node is not enough");
    assert!(matches!(error, Error::NotStored { .. }), "{error}");
    assert!(start.elapsed() < Duration::from_secs(12), "it took {:?}", start.elapsed());
}

#[compio_sim::test]
async fn test_a_node_with_too_much_to_do_says_so_and_is_not_broken() {
    let scene = ObjectScene::start(3, 3).await;
    // As many gateways, each with connections of its own, which know nothing of the others. The
    // slots that they reach have a volume then: a new one takes many steps
    let clients: Vec<_> = (0..28)
        .map(|_| {
            let meta = scene.store.connect();
            Client::new(MemoryCatalog::new(meta.clone()), meta, "a").with_trust(trust())
        })
        .collect();
    for client in &clients {
        write(client, "first", 1000).await;
        write(client, "larger", 100_000).await;
    }
    let slow = |delay| {
        for node in &scene.nodes {
            let faults =
                DiskFaults::new().slow(if delay > 0 { 1.0 } else { 0.0 }, Duration::from_secs(delay));
            Disk::from_machine(node.machine()).set_faults(faults);
        }
    };
    // A slot has room for one of these objects, and it takes 4 seconds on average
    slow(4);
    let data = Bytes::from(vec![7; 8 << 20]);
    // The last ones would have to wait for longer than 30 seconds
    let writes = clients.iter().enumerate().map(async |(number, client)| {
        let name = format!("a{number}");
        let writer = client.object_writer(BUCKET, &name, WriterOptions::default()).await;
        let mut writer = writer.expect("the store works");
        writer.write(data.clone()).await.expect("it is not stored yet");
        writer.close("etag", None).await.map(drop)
    });
    let results = join_all(writes).await;
    let refused = results.iter().filter(|result| matches!(result, Err(Error::Busy))).count();
    assert!(refused > 0, "{results:?}");
    assert!(results.iter().all(|result| matches!(result, Ok(()) | Err(Error::Busy))), "{results:?}");
    // At once, as no node counts as broken
    slow(0);
    compio::time::sleep(Duration::from_secs(30)).await;
    write(&scene.client, "last", 1000).await;
    scene.client.until_copied().await;
    assert_eq!(copies(&scene, "last").await, [3]);
}

#[compio_sim::test]
async fn test_a_gateway_with_slow_nodes_sends_new_clients_away_soon() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene.client, "first", 1000).await;
    write(&scene.client, "larger", 100_000).await;
    for node in &scene.nodes {
        let faults = DiskFaults::new().slow(1.0, Duration::from_secs(4));
        Disk::from_machine(node.machine()).set_faults(faults);
    }
    let data = Bytes::from(vec![7; 8 << 20]);
    let writes = (0..24).map(async |number| {
        let name = format!("a{number}");
        let writer = scene.client.object_writer(BUCKET, &name, WriterOptions::default()).await;
        let mut writer = writer.expect("the store works");
        let start = Instant::now();
        let written = writer.write(data.clone()).await;
        let waited = start.elapsed();
        match written {
            Ok(()) => writer.close("etag", None).await.map(drop),
            Err(error) => {
                assert!(waited < Duration::from_secs(21), "{name} waited for {waited:?}");
                Err(error)
            }
        }
    });
    let results = join_all(writes).await;
    let stored = results.iter().filter(|result| result.is_ok()).count();
    assert!((1..24).contains(&stored), "{results:?}");
    assert!(results.iter().all(|result| matches!(result, Ok(()) | Err(Error::Busy))), "{results:?}");
}

#[compio_sim::test]
async fn test_many_writers_never_wait_for_each_other() {
    let scene = ObjectScene::start(3, 3).await;
    // As many gateways, each with connections of its own
    let clients: Vec<_> = (0..3)
        .map(|_| {
            let meta = scene.store.connect();
            Client::new(MemoryCatalog::new(meta.clone()), meta, "a")
        })
        .collect();
    for client in &clients {
        write(client, "first", 1000).await;
        write(client, "larger", 100_000).await;
    }
    for node in &scene.nodes {
        Disk::from_machine(node.machine())
            .set_faults(DiskFaults::new().slow(1.0, Duration::from_millis(100)));
    }
    let data = Bytes::from(vec![7; 8 << 20]);
    let start = Instant::now();
    // Each slot has room for one of them
    join_all((0..12).map(async |number| {
        let client = &clients[number % clients.len()];
        let writer = client.object_writer(BUCKET, &format!("a{number}"), WriterOptions::default()).await;
        let mut writer = writer.expect("the store works");
        writer.write(data.clone()).await.expect("it is not stored yet");
        writer.close("etag", None).await.expect("there is room in time");
    }))
    .await;
    // 12 batches of a write and a sync in the worst case
    assert!(start.elapsed() < Duration::from_secs(4), "it took {:?}", start.elapsed());
}

#[compio_sim::test]
async fn test_a_large_write_fails_soon_when_two_disks_hang() {
    let scene = ObjectScene::start(3, 3).await;
    for number in 0..5 {
        write(&scene.client, &format!("first{number}"), 1000).await;
        write(&scene.client, &format!("larger{number}"), 100_000).await;
    }
    for node in &scene.nodes[..2] {
        let hour = Duration::from_secs(60 * 60);
        Disk::from_machine(node.machine()).set_faults(DiskFaults::new().slow(1.0, hour));
    }
    let start = Instant::now();
    // Several chunks, for which some have room and the others only are announced
    let data = Bytes::from(vec![7; 80 << 20]);
    let writer = scene.client.object_writer(BUCKET, "a", WriterOptions::default()).await;
    let mut writer = writer.expect("the store works");
    let written = async {
        writer.write(data).await?;
        writer.close("etag", None).await
    };
    let error = written.await.expect_err("one node is not enough");
    assert!(matches!(error, Error::NotStored { .. }), "{error}");
    assert!(start.elapsed() < Duration::from_secs(13), "it took {:?}", start.elapsed());
}

/// The others of a node need its disks more than the check.
#[compio_sim::test]
async fn test_a_check_leaves_most_of_the_disk_to_others() {
    let scene = ObjectScene::start(3, 3).await;
    for number in 0..300 {
        write(&scene.client, &format!("a{number}"), 10).await;
    }
    scene.client.until_copied().await;
    let meta = scene.store.connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let mut copies: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (_, chunks) in catalog.chunk_walk(None, 1000).await.expect("works").found {
        for chunk in chunks {
            for offset in chunk.offsets {
                copies.entry(offset.shelf).or_default().push(ExpectedCopy { offset, crc32c: chunk.crc32c });
            }
        }
    }
    let (shelf, copies) = copies.into_iter().max_by_key(|(_, copies)| copies.len()).expect("there are some");
    // Each read takes 20 ms, about
    let slow = DiskFaults::new().slow(1.0, Duration::from_millis(40));
    for node in &scene.nodes {
        Disk::from_machine(node.machine()).set_faults(slow.clone());
    }
    let nodes = GrpcNodes::new(meta).with_trust(trust());
    let start = Instant::now();
    let states = nodes.chunk_check(shelf, &copies).await.expect("it works");
    let (time, all) = (start.elapsed(), states.len() as u32);
    let count = states.iter().filter(|state| **state == CopyState::Same).count() as u32;
    // It stops, and says so
    assert!(Duration::from_secs(5) < time && time < Duration::from_secs(8), "{time:?}");
    assert!(states.iter().all(|state| [CopyState::Same, CopyState::NotChecked].contains(state)));
    assert!(all > 100 && 0 < count, "{count} of {all}");
    // Without a rest after each, it would be four times as many
    assert!(count < 100, "{count} of {all} in {time:?}");
}

/// Returns how many small requests were refused as their slot had no memory left.
fn refused(kind: &str) -> f64 {
    let mut page = Page::default();
    ouroblob_server::metrics(&mut page);
    let line = format!("ouroblob_exchange_refused_total{{kind=\"{kind}\"}} ");
    let text = page.into_text();
    text.lines().find_map(|found| found.strip_prefix(&line)).expect("it is there").parse().expect("a number")
}

#[compio_sim::test]
async fn test_small_objects_are_only_slower_when_the_nodes_are_full() {
    let scene = ObjectScene::start(3, 3).await;
    // Each has a stream to each node, with as much open as a slot has memory for
    let clients: Vec<_> = (0..10)
        .map(|_| {
            let meta = scene.store.connect();
            Client::new(MemoryCatalog::new(meta.clone()), meta, "a").with_trust(trust())
        })
        .collect();
    for client in &clients {
        write(client, "first", 60_000).await;
    }
    for node in &scene.nodes {
        let faults = DiskFaults::new().slow(1.0, Duration::from_millis(100));
        Disk::from_machine(node.machine()).set_faults(faults);
    }
    let before = refused("write");
    let data = Bytes::from(vec![7; 64 << 10]);
    let writes = (0..300).map(async |number| {
        let client = &clients[number % clients.len()];
        let writer = client.object_writer(BUCKET, &format!("a{number}"), WriterOptions::default()).await;
        let mut writer = writer.expect("the store works");
        writer.write(data.clone()).await.expect("it is not stored yet");
        writer.close("etag", None).await.expect("there is room in time");
    });
    let content = Content { seed: 60_000, size: 60_000 };
    let reads = (0..300).map(async |number| {
        compio::time::sleep(Duration::from_millis(number * 10)).await;
        let client = &clients[number as usize % clients.len()];
        let reader = client.object_reader(BUCKET, "first", ReaderOptions::default()).await;
        content.check(reader.expect("it is there"), 0..60_000).await.expect("it can be read all the same");
    });
    join(join_all(writes), join_all(reads)).await;
    assert!(refused("write") > before, "the nodes weren't full");
    for client in &clients {
        client.until_copied().await;
    }
    for number in 0..300 {
        assert_eq!(copies(&scene, &format!("a{number}")).await, [3], "a{number}");
    }
}

#[compio_sim::test]
async fn test_small_reads_are_fast_while_writes_hang() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene.client, "first", 60_000).await;
    scene.client.until_copied().await;
    let writes = OpFilter::any().kinds([DiskOp::Write]);
    for node in &scene.nodes {
        let disk = Disk::from_machine(node.machine());
        (1..1000).for_each(|n| disk.pause_at(n, Duration::from_secs(1000), writes.clone()));
    }
    // More than a stream may have open
    let hanging = join_all((0..300).map(async |number| {
        let writer =
            scene.client.object_writer(BUCKET, &format!("a{number}"), WriterOptions::default()).await;
        let mut writer = writer.expect("the store works");
        _ = writer.write(Bytes::from_static(b"small")).await;
        _ = writer.close("etag", None).await;
    }));
    let content = Content { seed: 60_000, size: 60_000 };
    let reads = async {
        for _ in 0..50 {
            compio::time::sleep(Duration::from_millis(100)).await;
            let start = Instant::now();
            let reader = scene.client.object_reader(BUCKET, "first", ReaderOptions::default()).await;
            content.check(reader.expect("it is there"), 0..60_000).await.expect("it can be read");
            assert!(start.elapsed() < SOON, "it took {:?}", start.elapsed());
        }
    };
    let first = select(Box::pin(hanging), Box::pin(reads)).await;
    assert!(matches!(first, Either::Right(_)), "the writes don't hang");
}
