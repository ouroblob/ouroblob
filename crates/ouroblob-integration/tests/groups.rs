//! Clients that read objects which a compactor has put into groups, when something is gone.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::pin::pin;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskOp;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use ouroblob::objects::BufferBudget;
use ouroblob::objects::ByteRange;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Contents;
use ouroblob_catalog::GroupVolume;
use ouroblob_catalog::Groups;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::Read;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_compactor::Nodes;
use ouroblob_compactor::VolumeKey;
use ouroblob_compactor::VolumeKind;
use ouroblob_compactor::VolumeWriter;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::trust;
use ouroblob_meta::Cluster;
use ouroblob_types::ShelfId;

const SECOND: Duration = Duration::from_secs(1);

/// Returns a scene with old objects in groups, whose compactor has stopped.
async fn grouped() -> ObjectScene {
    grouped_with(30, 1 << 20, 4 << 20).await
}

/// The same with so many objects of this size, and volumes of about this size.
async fn grouped_with(objects: usize, size: u64, group_volume: u64) -> ObjectScene {
    let scene = ObjectScene::start(8, 3).await;
    while scene.written.borrow().len() < objects {
        scene.write(Content { seed: 1, size }).await.expect("the nodes work");
    }
    // The nodes close their volumes after an hour
    sleep(3800 * SECOND).await;
    let options = CompactorOptions {
        min_age: 60 * SECOND,
        max_write_time: 30 * SECOND,
        delete_delay: 20 * SECOND,
        look_again: 30 * SECOND,
        group_volume,
        // The nodes are in two zones
        zone_safe_groups: false,
        ..CompactorOptions::default()
    };
    let meta = scene.store.connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let compactor = Compactor::new(catalog, meta.clone(), GrpcNodes::new(meta).with_trust(trust()), options);
    let compactor = compactor.expect("the times are right");
    for _ in 0..20 {
        let numbers = compactor.round().await.expect("works");
        assert_eq!(numbers.problems, 0, "{numbers}");
        sleep(10 * SECOND).await;
    }
    scene.check().await;
    scene
}

/// Returns the first volumes with data, one of each group.
async fn volumes(scene: &ObjectScene) -> Vec<GroupVolume> {
    let groups = MemoryCatalog::new(scene.store.connect()).group_list().await.expect("the store works");
    assert!(groups.len() > 1);
    groups.iter().map(|group| group.data[0]).collect()
}

async fn away() {
    let scene = grouped().await;
    for node in &scene.nodes[..2] {
        node.kill();
        // The first one isn't noticed yet
        scene.check().await;
        node.end_session();
        scene.check().await;
    }
}

async fn not_found() {
    let scene = grouped().await;
    let nodes = GrpcNodes::new(scene.store.connect()).with_trust(trust());
    for GroupVolume { shelf, volume, .. } in volumes(&scene).await {
        nodes.volume_delete(VolumeKey { shelf, volume }).await.expect("the node works");
    }
    scene.check().await;
}

async fn damaged() {
    let scene = grouped().await;
    let owners = scene.store.connect();
    for GroupVolume { shelf, volume, length } in volumes(&scene).await {
        let owner = owners.shelf_owner(shelf).await.expect("the store works").expect("it is there");
        let node = scene.nodes.iter().find(|node| node.id() == owner).expect("there is one");
        node.cut_power();
        let disk = Disk::from_machine(node.machine());
        let mut image = disk.snapshot();
        let name = format!("{volume}.vol");
        let files = image.list().into_iter().filter(|path| path.ends_with(&name));
        // Another disk of the node may have one with the same number
        let is_it = |bytes: &[u8]| bytes.len() as u64 == length;
        for file in files.collect::<Vec<_>>() {
            if image.read(&file).is_some_and(&is_it) {
                // Each chunk has something in one of these
                (1..length as usize / 65536).for_each(|at| image.corrupt(&file, at * 65536..at * 65536 + 9));
            }
        }
        disk.boot(&image);
        node.restart();
        scene.until_ready().await;
    }
    scene.check().await;
}

/// A node ends a call in which it hears nothing for a minute.
async fn slow() {
    let scene = ObjectScene::start(8, 3).await;
    while scene.written.borrow().len() < 130 {
        scene.write(Content { seed: 1, size: 1 << 20 }).await.expect("the nodes work");
    }
    sleep(4 * 3600 * SECOND).await;
    let options = CompactorOptions {
        min_age: 7200 * SECOND,
        max_write_time: 3600 * SECOND,
        max_rate: 1 << 20,
        repair_rate: 1 << 20,
        group_volume: 16 << 20,
        // The nodes are in two zones
        zone_safe_groups: false,
        ..CompactorOptions::default()
    };
    let meta = scene.store.connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let compactor = Compactor::new(catalog, meta.clone(), GrpcNodes::new(meta).with_trust(trust()), options);
    let compactor = compactor.expect("the times are right");
    let mut made = 0;
    for _ in 0..4 {
        let numbers = compactor.round().await.expect("works");
        assert_eq!(numbers.problems, 0, "{numbers}");
        made += numbers.groups_made;
        sleep(600 * SECOND).await;
    }
    assert!(made > 0);
    scene.check().await;
}

/// Runs a test that takes longer than an hour of the simulated clock.
fn long<F: Future<Output = ()> + 'static>(name: &str, test: fn() -> F) {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run(name, test);
}

#[test]
fn test_objects_in_groups_can_be_read_while_nodes_are_away() {
    long("away", away);
}

#[test]
fn test_objects_in_groups_can_be_read_when_volumes_are_gone() {
    long("not_found", not_found);
}

#[test]
fn test_objects_in_groups_can_be_read_when_volumes_are_damaged() {
    long("damaged", damaged);
}

#[test]
fn test_a_slow_compactor_makes_groups() {
    long("slow", slow);
}

/// What can't be read then must fail, and not wait forever.
async fn silent() {
    let scene = grouped().await;
    scene.nodes[0].kill();
    // Makes connections for restoring
    scene.check().await;
    for node in &scene.nodes[1..4] {
        compio_sim::net::partition(compio_sim::net::Group::outside(), node.machine());
    }
    let names: Vec<_> = scene.written.borrow().keys().cloned().collect();
    for name in names {
        let read = compio::time::timeout(300 * SECOND, scene.read(&name)).await;
        assert!(read.is_ok(), "{name} hangs");
    }
}

#[test]
fn test_a_read_ends_when_nodes_do_not_answer() {
    long("silent", silent);
}

/// Returns how many bytes the disks of all nodes have read of volumes so far.
fn bytes_read(scene: &ObjectScene) -> u64 {
    let disks = scene.nodes.iter().map(|node| Disk::from_machine(node.machine()));
    let of_disk = disks.map(|disk| {
        // More volumes than there are, as a list of the files would copy them all
        let files =
            (1..=2).flat_map(|disk| (0..100).map(move |id| format!("/ouroblob/disk{disk}/volumes/{id}.vol")));
        let reads = files.flat_map(|file| disk.trace(file)).filter(|entry| entry.kind == DiskOp::Read);
        reads.filter_map(|entry| entry.result?.ok()).sum::<usize>() as u64
    });
    of_disk.sum()
}

/// Stops the node that has the single copy of an object of a group. Returns the object, and
/// the shelf that is lost.
async fn lose_one(scene: &ObjectScene) -> (String, Content, ShelfId) {
    let catalog = MemoryCatalog::new(scene.store.connect());
    let mut found = None;
    let names: Vec<_> = scene.written.borrow().keys().cloned().collect();
    for name in names {
        let object = catalog.object_get(BUCKET, &name, Read::Fresh).await.expect("the store works");
        if let Contents::Chunks(chunks) = object.expect("it is there").contents
            && let [offset] = chunks[0].offsets[..]
        {
            found = Some((name, offset.shelf));
        }
    }
    let (name, lost) = found.expect("there is one");
    let owner = scene.store.connect().shelf_owner(lost).await.expect("the store works");
    let node = scene.nodes.iter().find(|node| Some(node.id()) == owner).expect("somebody has it");
    node.kill();
    node.end_session();
    let content = scene.written.borrow()[&name];
    (name, content, lost)
}

/// Restoring takes as many volumes as have data, but no more of each than what is wanted.
async fn cheap() {
    let scene = grouped_with(12, 8 << 20, 8 << 20).await;
    let catalog = MemoryCatalog::new(scene.store.connect());
    let data = catalog.group_list().await.expect("the store works")[0].data.len() as u64;
    let (name, content, _) = lose_one(&scene).await;
    let budget = BufferBudget::new(256 << 20);
    let client = scene.client.clone().with_buffers(budget.clone());
    let read = async |range: std::ops::Range<u64>| {
        let options = ReaderOptions { range: Some(ByteRange::Within(range.clone())) };
        let reader = client.object_reader(BUCKET, &name, options).await.expect("it is there");
        content.check(reader, range).await.expect("it can be restored");
    };
    let mut start = bytes_read(&scene);
    let mut cost = || {
        let before = std::mem::replace(&mut start, bytes_read(&scene));
        start - before
    };
    read(5000..9096).await;
    // The block that has it, what tells whether it is right, and what opening a volume takes
    let read_for_little = cost();
    assert!(read_for_little < data * (128 << 10), "{read_for_little} bytes of {data} volumes");
    sleep(60 * SECOND).await;
    read(0..content.size).await;
    let read_for_all = cost();
    assert!(read_for_all < data * content.size * 11 / 10, "{read_for_all} bytes of {data} volumes");
    sleep(60 * SECOND).await;
    join_all((0..4).map(|_| read(0..content.size))).await;
    // They share what is restored
    let read_for_four = cost();
    assert!(read_for_four < data * content.size * 11 / 10, "{read_for_four} bytes of {data} volumes");
    sleep(60 * SECOND).await;
    assert_eq!(budget.used(), 0, "nothing is kept for long");

    // While the memory is used up, one piece is restored after the other
    let budget = BufferBudget::new(1);
    let client = scene.client.clone().with_buffers(budget.clone());
    let reader = client.object_reader(BUCKET, &name, ReaderOptions::default()).await.expect("it is there");
    let peak = Cell::new(0);
    let read = pin!(content.check(reader, 0..content.size));
    let watch = pin!(async {
        loop {
            peak.set(budget.used().max(peak.get()));
            sleep(Duration::from_micros(100)).await;
        }
    });
    let Either::Left((result, _)) = select(read, watch).await;
    result.expect("it can be restored");
    let peak = peak.get();
    // What the reader has, and for one piece as much of each volume, and the result
    assert!(peak <= (data + 2) << 20, "{peak} bytes with {data} volumes");

    // Nothing is restored for those who have gone before it was their turn
    sleep(60 * SECOND).await;
    cost();
    let gone = (0..8).map(|piece| {
        let (client, name) = (&client, &name);
        async move {
            let options = ReaderOptions { range: Some(ByteRange::Within(piece << 20..(piece + 1) << 20)) };
            let mut reader = client.object_reader(BUCKET, name, options).await.expect("it is there");
            compio::time::timeout(Duration::from_millis(2), reader.read()).await.is_err()
        }
    });
    assert!(join_all(gone).await.contains(&true), "all were too fast");
    sleep(60 * SECOND).await;
    let read_for_nobody = cost();
    assert!(read_for_nobody <= data * (4 << 20), "{read_for_nobody} bytes of {data} volumes");
}

#[test]
fn test_no_more_is_read_than_it_takes_to_restore_a_range() {
    long("cheap", cheap);
}

/// What was restored gives way when others need more than half of the memory.
async fn room() {
    const MIB: u64 = 1 << 20;
    let scene = grouped_with(12, 8 * MIB, 8 * MIB).await;
    let (name, content, _) = lose_one(&scene).await;
    let budget = BufferBudget::new(24 * MIB);
    let client = scene.client.clone().with_buffers(budget.clone());
    for piece in 0..8 {
        let range = piece * MIB..(piece + 1) * MIB;
        let options = ReaderOptions { range: Some(ByteRange::Within(range.clone())) };
        let reader = client.object_reader(BUCKET, &name, options).await.expect("it is there");
        content.check(reader, range).await.expect("it can be restored");
    }
    assert_eq!(budget.used(), 8 * MIB, "all of it is kept for a moment");
    // It has room for its next chunk from the first byte on
    let writer = client.object_writer(BUCKET, "new", WriterOptions::default()).await;
    let mut writer = writer.expect("the bucket is there");
    writer.write(content.bytes(0..8 * MIB)).await.expect("the nodes work");
    writer.write(content.bytes(0..1)).await.expect("the nodes work");
    sleep(2 * SECOND).await;
    assert!(budget.used() <= 12 * MIB, "{} bytes are used", budget.used());
}

#[test]
fn test_restored_data_makes_room_for_writers() {
    long("room", room);
}

/// Nodes end connections after about an hour, but not what is still going on there.
async fn longer_than_a_connection() {
    let scene = ObjectScene::start(1, 1).await;
    let nodes = GrpcNodes::new(scene.store.connect()).with_trust(trust());
    let id = scene.nodes[0].id();
    // Written by somebody who comes back after each minute or so
    let mut writer = nodes.volume_create(id, VolumeKind::Data, 1 << 20, false).await.expect("there is room");
    let mut half = nodes.volume_create(id, VolumeKind::Parity, 1 << 20, false).await.expect("there is room");
    let (volume, gone) = (writer.volume(), half.volume());
    let mut written = Vec::new();
    for _ in 0..200 {
        let owner = vec![b'a'; 4000];
        written
            .push(writer.chunk_write(owner.into(), b"a chunk"[..].into()).await.expect("goes on").position);
        half.bytes_write(vec![0; 4096].into()).await.expect("goes on");
        sleep(50 * SECOND).await;
    }
    writer.close().await.expect("closes it");
    // The one who writes the other one goes away
    drop(half);
    sleep(SECOND).await;
    let list = nodes.volume_list(volume.shelf).await.expect("lists them").volumes;
    assert!(list.iter().any(|found| found.key == volume && !found.is_abandoned));
    let list = nodes.volume_list(gone.shelf).await.expect("lists them").volumes;
    assert!(list.iter().all(|found| found.key != gone), "{list:?}");

    let mut chunks = nodes.chunk_list(volume);
    let mut listed = Vec::new();
    while let Some(chunk) = chunks.next().await {
        listed.push(chunk.expect("goes on").offset.position);
        sleep(30 * SECOND).await;
    }
    assert_eq!(listed, written);
}

#[test]
fn test_a_volume_may_take_longer_than_a_connection() {
    long("longer_than_a_connection", longer_than_a_connection);
}
