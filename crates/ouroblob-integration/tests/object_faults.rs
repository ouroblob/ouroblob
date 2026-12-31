//! Clients that store objects while the nodes, their disks and the network fail. What
//! was stored must be there whatever happens.
#![cfg(compio_sim)]

use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskFaults;
use compio_sim::fs::OpFilter;
use compio_sim::net;
use compio_sim::net::Group;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::future::join;
use futures_util::future::join_all;
use ouroblob::objects::BufferBudget;
use ouroblob::objects::Error;
use ouroblob::objects::WriterOptions;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::StorageNode;

const EIO: i32 = 5;
const MINUTE: Duration = Duration::from_secs(60);

async fn sleep_up_to(ms: u64) {
    sleep(Duration::from_millis(below(ms))).await;
}

/// Lets something happen to a node, and waits until it is over.
async fn disturb(node: &StorageNode) {
    let machine = node.machine();
    match below(6) {
        0 => node.kill(),
        1 => node.cut_power(),
        2 => net::reset(Group::outside(), machine),
        3 => net::partition(Group::outside(), machine),
        4 => net::add_latency(Group::outside(), machine, Duration::from_millis(below(3000))),
        _ => Disk::from_machine(machine).fail_at(1 + below(20), EIO, OpFilter::any()),
    }
    sleep_up_to(5000).await;
    if chance(0.5) {
        node.end_session();
    }
    sleep_up_to(10_000).await;
    net::heal_all();
    Disk::from_machine(machine).stop_failing();
    // One that has given up its shelves gets them back only this way
    node.kill();
    node.restart();
}

/// Writes and reads objects until this is dropped.
fn work(scene: &Rc<ObjectScene>, can_read: bool) -> Vec<JoinHandle<()>> {
    let forever = |index| {
        let scene = scene.clone();
        spawn(async move {
            loop {
                sleep_up_to(1000).await;
                if index < 3 {
                    // It may fail, but then the object isn't there
                    let content = if chance(0.01) { Content::large(2) } else { Content::small() };
                    _ = scene.write(content).await;
                } else if can_read {
                    scene.read_any().await.expect("another node has it");
                }
            }
        })
    };
    (0..5).map(forever).collect()
}

#[compio_sim::test]
async fn test_any_one_node_can_be_gone() {
    let scene = Rc::new(ObjectScene::start(4, 3).await);
    let tasks = work(&scene, true);
    for _ in 0..2 {
        disturb(&scene.nodes[below(4) as usize]).await;
        scene.until_ready().await;
        // Until the client knows it
        sleep(Duration::from_secs(4)).await;
    }
    drop(tasks);
    scene.check().await;
    for node in &scene.nodes {
        node.kill();
        if chance(0.5) {
            node.end_session();
        }
        scene.check().await;
        node.restart();
        scene.until_ready().await;
        sleep(Duration::from_secs(4)).await;
    }
}

#[compio_sim::test]
async fn test_nothing_is_lost_when_everything_fails() {
    for replicas in [1, 3] {
        let scene = Rc::new(ObjectScene::start(3, replicas).await);
        let tasks = work(&scene, false);
        for _ in 0..2 {
            let disturb_all = join_all(scene.nodes.iter().filter(|_| chance(0.7)).map(disturb));
            let disturb_store = async {
                sleep_up_to(10_000).await;
                scene.store.set_away(true);
                sleep_up_to(5000).await;
                scene.store.set_away(false);
            };
            join(disturb_all, disturb_store).await;
            sleep_up_to(5000).await;
        }
        scene.until_ready().await;
        drop(tasks);
        sleep(Duration::from_secs(12)).await;
        scene.check().await;
    }
}

/// How long after a power cut another machine may lose its power, too. A chunk that has lost a
/// copy must be on disk elsewhere by then: nodes sync every 5 seconds, and the last copy that
/// a client waits for can come a little later than the one that is lost.
const PAUSE: Duration = Duration::from_secs(6);

#[compio_sim::test]
async fn test_machines_can_lose_their_power_one_after_the_other_without_syncs() {
    let scene = Rc::new(ObjectScene::start_with(3, 3, false).await);
    let mut last_cut = None::<Instant>;
    for round in 0..5 {
        let tasks = work(&scene, false);
        sleep_up_to(5000).await;
        sleep(last_cut.map_or(Duration::ZERO, |cut| PAUSE.saturating_sub(cut.elapsed()))).await;
        let node = &scene.nodes[round % 3];
        node.cut_power();
        last_cut = Some(Instant::now());
        // Some are still written without it
        sleep_up_to(3000).await;
        drop(tasks);
        node.end_session();
        node.restart();
        scene.until_ready().await;
        // Not before: nobody has made the copies again that were lost earlier, so it may have
        // the only one
        scene.check().await;
    }
    assert!(!scene.written.borrow().is_empty());
}

/// Others may think by then that a node is gone for good.
#[compio_sim::test]
async fn test_nothing_is_written_to_nodes_that_nobody_has_heard_of_for_a_minute() {
    let scene = ObjectScene::start(3, 3).await;
    scene.write(Content::small()).await.expect("works");
    let options = WriterOptions::default();
    let mut writer = scene.client.object_writer(BUCKET, "long", options).await.expect("works");
    let piece = || Bytes::from(vec![7; 10 << 20]);
    writer.write(piece()).await.expect("works");
    scene.store.set_away(true);
    sleep(Duration::from_secs(90)).await;
    let mut result = Ok(());
    for _ in 0..3 {
        result = result.and(writer.write(piece()).await);
    }
    result = result.and(writer.close("etag", None).await.map(drop));
    assert!(matches!(result, Err(Error::Cluster(_))), "{result:?}");
    scene.store.set_away(false);
    scene.until_ready().await;
    scene.write(Content::small()).await.expect("works again");
    scene.check().await;
}

#[test]
fn test_an_object_can_take_longer_than_a_connection() {
    let limit = |builder: &mut compio_sim::Builder| {
        builder.time_limit(MINUTE * 120);
    };
    compio_sim::runner::Config::from_env()
        .configure(limit)
        .run("test_an_object_can_take_longer_than_a_connection", write_for_long);
}

async fn write_for_long() {
    let scene = ObjectScene::start_with(1, 1, false).await;
    // The node ends a connection after 54 to 66 minutes, and 10 minutes later all that is still
    // going on there. The client ends one that isn't used
    for _ in 0..53 {
        scene.write(Content { seed: 1, size: 1 }).await.expect("works");
        sleep(MINUTE).await;
    }
    let client = scene.client.clone().with_buffers(BufferBudget::new(1 << 20));
    let mut writer = client.object_writer(BUCKET, "slow", WriterOptions::default()).await.expect("begins");
    let piece = || Bytes::from(vec![7; 1 << 20]);
    writer.write(piece()).await.expect("nothing fails");
    sleep(MINUTE * 13).await;
    // Nearly always, a chunk is on its way, for a time in which the node often does that. More
    // would only take memory, as the disk is there. A slot that has had nothing to do makes a new
    // volume first, in some steps. All of them together must take less than the 10 seconds after
    // which the client gives up, as there is no other node
    Disk::from_machine(scene.nodes[0].machine())
        .set_faults(DiskFaults::new().slow(1.0, Duration::from_secs(1)));
    let start = Instant::now();
    while start.elapsed() < MINUTE * 7 {
        writer.write(piece()).await.expect("nothing fails");
    }
    writer.close("etag", None).await.expect("nothing fails");
}
