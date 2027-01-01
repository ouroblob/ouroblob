//! Real processes on real file systems, whose disks fail, hang, fill up and are pulled out.
//! Clients use them meanwhile, and know what must be in each object.
//!
//! It makes disks out of files, with loop devices and device mapper, for which it needs root:
//! `just disk-test` runs each test by itself, and cleans up.
#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

#[path = "../program/aging.rs"]
mod aging;
#[path = "../program/process.rs"]
#[allow(dead_code, reason = "the tests of the program use the rest")]
mod process;
mod scene;

use std::time::Duration;

use compio::time::sleep;
use futures_util::future::join;

use crate::scene::EACH_KIND;
use crate::scene::Scene;
use crate::scene::until;

/// For how long clients work before a fault, and during one.
const SECONDS: u64 = 20;

#[compio::test]
#[ignore = "it needs root: `just disk-test`"]
async fn test_a_disk_that_cannot_be_read() {
    let scene = Scene::start().await;
    let day = scene.day();
    scene.work(&day, SECONDS, &[]).await;
    // Only what is in a closed volume is read from the disk by the daily check
    (1..=4).for_each(|node| scene.restart(node, || {}));
    for disk in EACH_KIND {
        scene.until_state(disk, disk.node, "online").await;
        scene.disk("fails-reads", disk);
    }
    scene.forget_files();
    scene.work(&day, SECONDS, &EACH_KIND).await;
    day.check_all().await;
    assert_eq!(day.wrong(), Vec::<String>::new());

    // This is the first daily check. It finds what can't be read, unless the whole disk counts
    // as one that fails by then
    scene.start_compactor();
    let shelves = EACH_KIND.map(|disk| scene.state(disk, disk.node).expect("it is still there").0);
    until("all copies that can't be read are replaced", async || {
        let status = scene.status();
        let is_failing = |shelf: &u64| {
            let all = status["shelves"].as_array().expect("a list");
            all.iter().any(|found| found["id"] == *shelf && found["state"] == "failing")
        };
        let check = &status["check"];
        shelves.iter().all(is_failing) || check["bad"].as_u64() > Some(0) && check["bad"] == check["replaced"]
    })
    .await;
    for disk in EACH_KIND {
        scene.repair(disk);
        scene.until_state(disk, disk.node, "online").await;
    }
    scene.work(&day, SECONDS, &[]).await;
    scene.check(&day, &[]).await;
}

#[compio::test]
#[ignore = "it needs root: `just disk-test`"]
async fn test_a_disk_that_cannot_be_written() {
    let scene = Scene::start().await;
    scene.start_compactor();
    let day = scene.day();
    for disk in EACH_KIND {
        scene.work(&day, SECONDS, &[]).await;
        let fault = async {
            sleep(Duration::from_secs(SECONDS / 2)).await;
            scene.disk("fails-writes", disk);
        };
        join(scene.work(&day, 2 * SECONDS, &[disk]), fault).await;
        let shelf = scene.until_state(disk, disk.node, "failing").await;
        // What is on it can still be read, so that counts
        scene.check(&day, &[]).await;

        // It does, but nobody trusts it before somebody has looked at it
        scene.disk("works", disk);
        scene.work(&day, 2 * SECONDS, &[disk]).await;
        assert_eq!(scene.state(disk, disk.node), Some((shelf, "failing".to_owned())));
        scene.repair(disk);
        assert_eq!(scene.until_state(disk, disk.node, "online").await, shelf);
        scene.work(&day, SECONDS, &[]).await;
        scene.check(&day, &[]).await;
    }
}

#[compio::test]
#[ignore = "it needs root: `just disk-test`"]
async fn test_a_disk_that_fails_for_good() {
    let scene = Scene::start().await;
    scene.start_compactor();
    let day = scene.day();
    for (index, disk) in EACH_KIND.into_iter().enumerate() {
        let gone = &EACH_KIND[..=index];
        scene.work(&day, SECONDS, &EACH_KIND[..index]).await;
        let fault = async {
            sleep(Duration::from_secs(SECONDS / 2)).await;
            scene.disk("fails", disk);
        };
        join(scene.work(&day, 2 * SECONDS, gone), fault).await;
        scene.until_state(disk, disk.node, "failing").await;
        let shelves: Vec<_> =
            gone.iter().map(|disk| scene.state(*disk, disk.node).expect("it is still mounted").0).collect();
        scene.check(&day, &shelves).await;
    }
}

#[compio::test]
#[ignore = "it needs root: `just disk-test`"]
async fn test_a_disk_that_hangs() {
    let scene = Scene::start().await;
    scene.start_compactor();
    let day = scene.day();
    for disk in EACH_KIND {
        scene.work(&day, SECONDS, &[]).await;
        let fault = async {
            sleep(Duration::from_secs(SECONDS / 2)).await;
            scene.disk("hangs", disk);
        };
        // Longer than a client waits for an answer
        join(scene.work(&day, 4 * SECONDS, &[disk]), fault).await;
        let shelf = scene.until_state(disk, disk.node, "failing").await;
        day.check_all().await;
        assert_eq!(day.wrong(), Vec::<String>::new());

        // Nothing was wrong with it, so nobody has to do anything
        scene.disk("works", disk);
        assert_eq!(scene.until_state(disk, disk.node, "online").await, shelf);
        scene.work(&day, SECONDS, &[]).await;
        scene.check(&day, &[]).await;
    }
}

#[compio::test]
#[ignore = "it needs root: `just disk-test`"]
async fn test_a_disk_that_is_pulled_out() {
    let scene = Scene::start().await;
    scene.start_compactor();
    let day = scene.day();
    let new_node = 5;
    for disk in EACH_KIND {
        let (shelf, _) = scene.state(disk, disk.node).expect("it is there");
        // It comes back to its node, and then goes to one that had none
        for node in [disk.node, new_node] {
            scene.work(&day, SECONDS, &EACH_KIND).await;
            // It is on the disk by the time that this is pulled out
            let chunk = scene.chunk_on(shelf).await;
            let fault = async {
                sleep(Duration::from_secs(SECONDS / 2)).await;
                scene.pull(disk, disk.node);
            };
            join(scene.work(&day, 2 * SECONDS, &EACH_KIND), fault).await;
            scene.until_status(shelf, "away").await;
            until("its node knows that it is gone", async || scene.state(disk, disk.node).is_none()).await;
            scene.check(&day, &[shelf]).await;

            scene.put_in(disk, node).await;
            if node == disk.node {
                // If a volume was open there as it was pulled out, that couldn't be closed, and this
                // process remembers it. So the disk can be read, but nobody trusts it before somebody
                // has looked at it. Otherwise all that was confirmed is there, and it is used again
                let (found, state) = scene.until_usable(disk, node).await;
                assert_eq!(found, shelf);
                scene.read_on(shelf, &chunk).await;
                if state == "failing" {
                    scene.until_state(disk, node, "failing").await;
                    scene.restart(node, || {});
                }
            }
            assert_eq!(scene.until_state(disk, node, "online").await, shelf);
            scene.read_on(shelf, &chunk).await;
            scene.work(&day, SECONDS, &EACH_KIND).await;
            scene.check(&day, &[]).await;
        }
        // No node may have two disks that were in different ones
        scene.pull(disk, new_node);
        scene.until_status(shelf, "away").await;
        scene.check(&day, &[shelf]).await;
    }
}

#[compio::test]
#[ignore = "it needs root: `just disk-test`"]
async fn test_a_disk_that_is_full() {
    let scene = Scene::start().await;
    scene.start_compactor();
    let day = scene.day();
    for disk in EACH_KIND {
        scene.work(&day, SECONDS, &[]).await;
        let fault = async {
            sleep(Duration::from_secs(SECONDS / 2)).await;
            scene.fill(disk, true);
        };
        join(scene.work(&day, 3 * SECONDS, &[disk]), fault).await;
        let shelf = scene.until_state(disk, disk.node, "full").await;
        scene.check(&day, &[]).await;
        // It gets room again, and data
        scene.fill(disk, false);
        assert_eq!(scene.until_state(disk, disk.node, "online").await, shelf);
        scene.work(&day, SECONDS, &[]).await;
        scene.check(&day, &[]).await;
    }
}
