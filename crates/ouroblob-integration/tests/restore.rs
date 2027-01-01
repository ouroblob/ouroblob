//! The state of the cluster is lost, and an older one comes back.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::num::NonZeroU32;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob::objects::Client;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::StorageNode;
use ouroblob_integration::trust;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::GROUP_DATA;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;
use ouroblob_types::ShelfId;

/// All but this is shorter than in a real cluster, or a test would take most of an hour: nodes close
/// their volumes after an hour.
const CLOSE: Duration = Duration::from_secs(60 * 60);
const MINUTE: Duration = Duration::from_secs(60);
const MIN_AGE: Duration = Duration::from_secs(30 * 60);
/// Longer than it takes until the volumes from right before the snapshot are closed, old and packed.
const LONG_DELAY: Duration = Duration::from_secs(120 * 60);
const SHORT_DELAY: Duration = Duration::from_secs(5 * 60);

/// What a compactor has done.
#[derive(Clone, Copy, Debug, Default)]
struct Done {
    freed: u64,
    groups_made: u64,
    problems: u64,
}

/// A compactor that works until this is dropped.
struct Working {
    done: Rc<Cell<Done>>,
    _task: JoinHandle<()>,
}

fn compactor(scene: &ObjectScene, delete_delay: Duration) -> Working {
    let options = CompactorOptions {
        interval: MINUTE,
        min_age: MIN_AGE,
        max_write_time: MIN_AGE / 2,
        delete_delay,
        look_again: 5 * MINUTE,
        repair_interval: 5 * MINUTE,
        repair_after: 5 * MINUTE,
        settle_time: MINUTE,
        group_volume: 4 << 20,
        // The nodes are in two zones
        zone_safe_groups: false,
        ..CompactorOptions::default()
    };
    let meta = scene.store.connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let compactor = Compactor::new(catalog, meta.clone(), GrpcNodes::new(meta).with_trust(trust()), options)
        .expect("the times are right");
    let done = Rc::<Cell<Done>>::default();
    let shared = done.clone();
    let task = spawn(async move {
        loop {
            let numbers = compactor.round().await.expect("the store works");
            let mut done = shared.get();
            done.freed += numbers.volumes_freed;
            done.groups_made += numbers.groups_made;
            done.problems += numbers.problems;
            shared.set(done);
            sleep(options.interval).await;
        }
    });
    Working { done, _task: task }
}

fn content() -> Content {
    if chance(0.3) { Content::small() } else { Content { seed: rand::u64(), size: 1 << 20 } }
}

async fn write(scene: &ObjectScene, count: usize) {
    for _ in 0..count {
        scene.write(content()).await.expect("the nodes work");
    }
}

/// Starts nodes whose groups have three volumes, so that few are enough.
async fn start(nodes: u64, replicas: u32) -> ObjectScene {
    let scene = ObjectScene::start(nodes, replicas).await;
    let meta = scene.store.connect();
    meta.config_set(GROUP_DATA, NonZeroU32::new(2).expect("not zero")).await.expect("the store works");
    meta.config_set(GROUP_PARITY, 1).await.expect("the store works");
    scene
}

/// Starts all processes anew with the older state, as it is after a restore. Nodes can also go on,
/// although they should not.
async fn restart(scene: &mut ObjectScene, nodes_go_on: bool, restore: impl FnOnce()) {
    if !nodes_go_on {
        scene.nodes.iter().for_each(StorageNode::kill);
    }
    restore();
    if !nodes_go_on {
        scene.nodes.iter().for_each(StorageNode::restart);
    }
    let meta = scene.store.connect();
    scene.client = Client::new(MemoryCatalog::new(meta.clone()), meta, "a").with_trust(trust());
    sleep(Duration::from_secs(30)).await;
}

/// Has groups and copies, and `age` after the snapshot its state again. Meanwhile, objects are
/// written, replaced and deleted, others are packed into groups, a node is lost for good, a new
/// one gets new disks, and the format goes up.
///
/// Returns also the new node, whose disks the state doesn't know.
async fn older_state(age: Duration, delete_delay: Duration) -> (ObjectScene, StorageNode) {
    let mut scene = start(4, 3).await;
    let meta = scene.store.connect();
    meta.config_set(CLUSTER_FORMAT, 1).await.expect("the store works");
    // Enough for a group
    for _ in 0..20 {
        scene.write(Content { seed: rand::u64(), size: 1 << 20 }).await.expect("the nodes work");
    }
    let mut working = compactor(&scene, delete_delay);
    sleep(CLOSE + MIN_AGE + 20 * MINUTE).await;
    assert!(working.done.get().groups_made > 0);
    write(&scene, 10).await;

    let snapshot = scene.store.snapshot();
    let (written, mut missing) = (scene.written.borrow().clone(), scene.missing.borrow().clone());
    let mut names: Vec<_> = written.keys().cloned().collect();
    meta.config_set(CLUSTER_FORMAT, ouroblob_meta::FORMAT).await.expect("the store works");
    let (losing, adding, starting) = (below(6), below(6), below(12));
    for step in 0..6 {
        if step == adding {
            scene.nodes.push(StorageNode::start(&scene.store, 5, "a", true));
            scene.until_ready().await;
        }
        if step == losing {
            let node = scene.nodes.remove(below(4) as usize);
            node.kill();
            node.end_session();
        }
        if step == starting {
            assert_eq!(working.done.get().problems, 0);
            working = compactor(&scene, delete_delay);
        }
        write(&scene, 2).await;
        for _ in 0..below(4) {
            let name = names.swap_remove(below(names.len() as u64) as usize);
            scene.written.borrow_mut().remove(&name);
            if chance(0.5) {
                scene.client.object_delete(BUCKET, &name, None).await.expect("the store works");
                continue;
            }
            let content = content();
            let writer = scene.client.object_writer(BUCKET, &name, WriterOptions::default()).await;
            let mut writer = writer.expect("the nodes work");
            for piece in content.pieces(0..content.size) {
                writer.write(piece).await.expect("the nodes work");
            }
            writer.close("etag", None).await.expect("the nodes work");
            scene.written.borrow_mut().insert(name, content);
        }
        sleep(age / 6).await;
    }
    scene.check().await;
    assert_eq!(working.done.get().problems, 0);
    drop(working);

    missing.extend(scene.written.borrow().keys().filter(|name| !written.contains_key(*name)).cloned());
    let store = scene.store.clone();
    restart(&mut scene, chance(0.3), || store.restore(&snapshot)).await;
    scene.written.replace(written);
    scene.missing.replace(missing);
    let at = scene.nodes.iter().position(|node| node.id().get() == 5).expect("it was added");
    let new = scene.nodes.remove(at);
    scene.until_ready().await;
    (scene, new)
}

async fn long_delay() {
    let (mut scene, new) = older_state(LONG_DELAY - MINUTE * (5 + below(20) as u32), LONG_DELAY).await;
    scene.check().await;

    // The disks that came later are refused, and others get their numbers
    assert!(!new.is_ready());
    scene.nodes.push(StorageNode::start(&scene.store, 6, "b", true));
    scene.until_ready().await;
    for shelf in [9, 10] {
        let owner = scene.store.shelf_owner(ShelfId::new(shelf)).expect("it is there");
        assert_eq!(owner.get(), 6);
    }
    assert!(!new.is_ready());

    let working = compactor(&scene, LONG_DELAY);
    write(&scene, 4).await;
    sleep(LONG_DELAY - 5 * MINUTE).await;
    assert_eq!(working.done.get().freed, 0, "it waits after a start");
    scene.check().await;
    sleep(CLOSE + MIN_AGE + 20 * MINUTE).await;
    let done = working.done.get();
    assert!(done.freed > 0, "nothing lists what was written after the snapshot");
    assert_eq!(done.problems, 0);
    scene.check().await;
}

async fn short_delay() {
    let (scene, _) = older_state(LONG_DELAY - 5 * MINUTE, SHORT_DELAY).await;
    // A node that goes on may still have open what was deleted, and can read it until it restarts
    scene.nodes.iter().for_each(StorageNode::kill);
    scene.nodes.iter().for_each(StorageNode::restart);
    sleep(Duration::from_secs(30)).await;
    scene.until_ready().await;
    let names: Vec<_> = scene.written.borrow().keys().cloned().collect();
    let mut lost = 0;
    for name in &names {
        lost += u32::from(scene.read(name).await.is_err());
    }
    assert!(lost > 0);
}

/// Two nodes leave, one after the other, once their data is on others. The older state doesn't
/// know the new places, and needs what has left.
async fn nodes_that_left() {
    let mut scene = start(4, 2).await;
    // So many that both copies of some are on the two nodes, which are in different zones
    for _ in 0..80 {
        scene.write(Content::small()).await.expect("the nodes work");
    }
    let snapshot = scene.store.snapshot();
    let working = compactor(&scene, LONG_DELAY);
    let mut left = Vec::new();
    for _ in 0..2 {
        let node = scene.nodes.remove(0);
        node.kill();
        node.end_session();
        left.push(node);
        sleep(20 * MINUTE).await;
        scene.check().await;
    }
    drop(working);
    let store = scene.store.clone();
    restart(&mut scene, false, || store.restore(&snapshot)).await;
    scene.until_ready().await;
    let names: Vec<_> = scene.written.borrow().keys().cloned().collect();
    let mut lost = 0;
    for name in &names {
        lost += u32::from(scene.read(name).await.is_err());
    }
    assert!(lost > 0, "both copies of some were on these two");

    // Their disks are still there
    left.iter().for_each(StorageNode::restart);
    scene.nodes.extend(left);
    scene.until_ready().await;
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
fn test_an_older_state_finds_all_its_data_within_the_delay() {
    long("long_delay", long_delay);
}

#[test]
fn test_an_older_state_misses_data_after_the_delay() {
    long("short_delay", short_delay);
}

#[test]
fn test_an_older_state_needs_the_disks_that_have_left_since() {
    long("nodes_that_left", nodes_that_left);
}
