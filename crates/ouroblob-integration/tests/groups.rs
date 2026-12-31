//! Clients that read objects which a compactor has put into groups, when something is gone.
#![cfg(compio_sim)]

use std::time::Duration;

use compio::time::sleep;
use compio_sim::fs::Disk;
use ouroblob_catalog::GroupVolume;
use ouroblob_catalog::Groups;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_compactor::Nodes;
use ouroblob_compactor::VolumeKey;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::trust;
use ouroblob_meta::Cluster;

const SECOND: Duration = Duration::from_secs(1);

/// Returns a scene with old objects in groups, whose compactor has stopped.
async fn grouped() -> ObjectScene {
    let scene = ObjectScene::start(8, 3).await;
    while scene.written.borrow().len() < 30 {
        scene.write(Content { seed: 1, size: 1 << 20 }).await.expect("the nodes work");
    }
    // The nodes close their volumes after an hour
    sleep(3800 * SECOND).await;
    let options = CompactorOptions {
        min_age: 60 * SECOND,
        max_write_time: 30 * SECOND,
        delete_delay: 20 * SECOND,
        look_again: 30 * SECOND,
        group_volume: 4 << 20,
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
