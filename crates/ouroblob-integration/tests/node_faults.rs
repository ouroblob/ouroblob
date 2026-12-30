//! A node that runs while things go wrong around it, at random times: the store,
//! its claims, its disks, its process and the power.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::fs::CrashPoint;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskFaults;
use compio_sim::fs::OpFilter;
use compio_sim::process;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use compio_sim::sometimes;
use ouroblob_integration::NodeProcess;
use ouroblob_integration::RemoteMeta;
use ouroblob_integration::Scene;
use ouroblob_integration::SceneDisk;
use ouroblob_integration::node_options;
use ouroblob_integration::plug;
use ouroblob_meta::MemoryStore;
use ouroblob_node::Ctl;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

const EIO: i32 = 5;
const ENOSPC: i32 = 28;
const GIB: u64 = 1 << 30;
/// The most that an operation takes on a disk that hangs.
const HANG: Duration = Duration::from_secs(300);
/// Enough for the node to deal with all that has happened.
const SETTLED: Duration = Duration::from_secs(65);

fn seconds(below: u64) -> Duration {
    Duration::from_millis(compio_sim::rand::below(below * 1000))
}

/// Ends the process, and starts it again while its last session is there or not.
async fn kill(scene: &Scene, node: &NodeProcess) {
    let session = node.kill();
    scene.disturb();
    if chance(0.5) {
        sleep(seconds(20)).await;
        session.end_session();
        scene.restart(node);
    } else {
        scene.restart(node);
        sleep(seconds(20)).await;
        session.end_session();
        scene.disturb();
    }
}

/// Cuts the power in the middle of the work.
async fn cut_power(scene: &Scene, node: &NodeProcess) {
    scene.disturb();
    let disk = Disk::current();
    let point = if chance(0.5) { CrashPoint::Before } else { CrashPoint::After };
    disk.crash_at(1 + below(20), point, OpFilter::any());
    for _ in 0..300 {
        if disk.is_crashed() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    sometimes!(disk.is_crashed(), "the power is cut in the middle of an operation");
    let session = node.kill();
    if disk.is_crashed() {
        disk.restart();
    } else {
        // Nothing is written at all
        disk.stop_failing();
        disk.power_loss();
    }
    session.end_session();
    scene.restart(node);
}

async fn break_something(scene: &Scene, node: &NodeProcess) {
    let disk = &scene.disks[below(4) as usize];
    match below(16) {
        0 => {
            scene.set_away(!scene.is_away());
            sometimes!(scene.is_away(), "the store goes away");
        }
        1 => {
            scene.set_lossy(!scene.is_lossy());
            sometimes!(scene.is_lossy(), "answers get lost");
        }
        2 => {
            scene.end_session(node);
            sometimes!(true, "the session ends");
        }
        3 | 4 => {
            if !scene.give_back(disk) && disk.is_quiet() {
                scene.take(disk, node).await;
                sometimes!(true, "another node takes a shelf");
            }
        }
        5 => {
            if !scene.end_twin() {
                scene.start_twin(node).await;
                sometimes!(true, "another process takes the id");
            }
        }
        6 => {
            disk.fail_at(1 + below(8), EIO);
            sometimes!(true, "an operation fails");
        }
        7 => {
            disk.fail_at(1 + below(8), ENOSPC);
            sometimes!(true, "an operation finds the disk full");
        }
        8 => fill(disk, node),
        9 | 10 => {
            if disk.other.borrow().is_none() {
                let hangs = disk.hang(1 + below(3), seconds(HANG.as_secs()));
                sometimes!(hangs, "a disk hangs");
            }
        }
        11 if !disk.is_missing() && chance(0.5) => {
            disk.cover().await;
            sometimes!(disk.is_missing(), "another disk is mounted over one");
        }
        11 => {
            disk.set_missing(!disk.is_missing()).await;
            sometimes!(disk.is_missing(), "a disk is missing");
        }
        12 => {
            let moved = scene.move_disk(disk).await;
            sometimes!(moved, "a disk is plugged in at another name");
        }
        13 => {
            scene.toggle_empty().await;
            sometimes!(true, "a directory without a disk comes or goes");
        }
        14 => {
            kill(scene, node).await;
            sometimes!(true, "the process is killed");
        }
        _ => {
            cut_power(scene, node).await;
            sometimes!(true, "the power is cut");
        }
    }
}

/// Changes how much is free on a disk.
fn fill(disk: &SceneDisk, node: &NodeProcess) {
    let Some(ctl) = node.ctl() else { return };
    let Some(shelf) = ctl.shelves().into_iter().find(|shelf| shelf.info().id == disk.shelf()) else { return };
    let free_bytes = [0, GIB - 1, 64 * GIB, 500 * GIB, 1024 * GIB][below(5) as usize];
    shelf.set_free_bytes(free_bytes);
    disk.disturb(Duration::ZERO);
    sometimes!(free_bytes < GIB, "a disk is almost full");
}

async fn run() {
    Disk::current()
        .set_faults(DiskFaults::new().cancelled_write_lands(0.5).slow(0.05, Duration::from_millis(50)));
    let (scene, node) = Scene::start().await;
    compio::runtime::spawn({
        let (scene, node) = (scene.clone(), node.clone());
        async move {
            loop {
                sleep(Duration::from_secs(4)).await;
                sometimes!(scene.check(&node), "all is checked in between");
            }
        }
    })
    .detach();

    for _ in 0..25 {
        sleep(seconds(if chance(0.2) { 200 } else { 40 })).await;
        break_something(&scene, &node).await;
    }

    scene.calm_down(HANG);
    sleep(HANG + SETTLED).await;
    assert!(scene.check(&node), "something is still going on");
    for disk in &scene.disks {
        scene.give_back(disk);
        if disk.is_missing() {
            disk.set_missing(false).await;
        }
    }
    sleep(SETTLED).await;
    assert!(scene.check(&node), "something is still going on");
    cut_power(&scene, &node).await;
    sleep(SETTLED).await;
    assert!(scene.check(&node), "something is still going on");
    let ctl = node.ctl().expect("runs");
    assert_eq!(ctl.shelves().len(), scene.disks.len());
    assert!(scene.synced.count() > 100, "only {} chunks", scene.synced.count());
    scene.synced.check(&ctl.shelves()).await;
}

#[compio_sim::test]
async fn test_a_node_gets_over_everything_that_happens_to_it() {
    let done = Rc::new(Cell::new(false));
    // On a machine, so that the node can be on the same one, and use its disks
    process::spawn("faults", {
        let done = done.clone();
        move || {
            let done = done.clone();
            async move {
                run().await;
                done.set(true);
            }
        }
    });
    while !done.get() {
        sleep(Duration::from_secs(1)).await;
    }
}

#[compio_sim::test]
async fn test_everything_is_reported_again_after_an_answer_got_lost() {
    let store = MemoryStore::new();
    let (session, lossy) = (store.connect(), Rc::new(Cell::new(false)));
    plug("/ouroblob/disk1", 1, ouroblob_types::Disk::Ssd).await.expect("the disk works");
    let meta = RemoteMeta::new(session.clone(), lossy.clone());
    let options = node_options(1);
    let ctl = Ctl::start(meta, options).await.expect("starts");
    let run = compio::runtime::spawn(async move { ctl.run().await });
    for _ in 0..10 {
        // The next claim is new, but the node may not get to know that
        session.end_session();
        lossy.set(true);
        sleep(Duration::from_secs(11)).await;
        lossy.set(false);
        sleep(SETTLED).await;
        assert!(store.node_stats(NodeId::new(1)).is_some(), "the node was not reported");
        assert!(store.shelf_stats(ShelfId::new(1)).is_some(), "the shelf was not reported");
    }
    drop(run);
}
