//! Data moves to emptier disks.

use std::rc::Rc;
use std::time::Duration;

use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;
use ouroblob_meta::ShelfStatus;
use ouroblob_types::Disk;

use crate::group::rounds;
use crate::scene::Scene;
use crate::scene::options;

/// Returns which part of each disk is used by volumes that records list.
async fn levels(scene: &Scene, size: u64) -> Vec<f64> {
    let mut levels = Vec::new();
    for node in scene.nodes() {
        let listed = scene.listed_on(node.shelf_id()).await;
        let volumes = node.volumes().await.expect("it runs");
        let used: u64 =
            volumes.iter().filter(|volume| listed.contains(&volume.key)).map(|volume| volume.length).sum();
        levels.push(used as f64 / size as f64);
    }
    levels
}

async fn fill(scene: &Scene, objects: u32) {
    for index in 0..objects {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
}

fn difference(levels: &[f64]) -> f64 {
    levels.iter().copied().fold(0.0, f64::max) - levels.iter().copied().fold(1.0, f64::min)
}

/// Fills six nodes, and then adds two that are empty.
async fn new_nodes_get_data(parity: u32, size: u64) {
    let scene: Rc<Scene> = Scene::with_disks(8, size).await;
    scene.store.connect().config_set(GROUP_PARITY, parity).await.expect("the store works");
    for node in &scene.nodes()[6..] {
        node.lose();
    }
    for index in 0..80 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in &scene.nodes()[..6] {
        node.close().await;
    }
    // First without that, until all is where it should be
    let still = CompactorOptions { max_difference: 1.0, ..options() };
    let (session, compactor) = scene.compactor(still, 0.0);
    rounds(&compactor, 200).await;
    for node in &scene.nodes()[6..] {
        node.start().await;
    }
    let before = levels(&scene, size).await;
    assert!(difference(&before) > 0.3, "{before:?}");
    rounds(&compactor, 100).await;
    assert_eq!(levels(&scene, size).await, before, "it is turned off");
    session.end_session();

    let (_, compactor) = scene.compactor(options(), 0.0);
    let numbers = rounds(&compactor, 600).await;
    let after = levels(&scene, size).await;
    // Space that was moved off a disk comes back only later. Whoever goes by that moves far more.
    // Groups move as a whole
    let moved: u64 = numbers.iter().map(|numbers| numbers.bytes_moved).sum();
    let got = (after[6] + after[7]) * size as f64;
    let limit = if parity == 0 { 1.25 } else { 2.7 };
    assert!(moved as f64 <= limit * got, "{moved} bytes moved, and the new nodes got only {got}");
    // The smaller disk has room for 16 volumes, and a part of each volume isn't used. The last volume
    // with data of a new group gets what is left, which is little with chunks that are so large for a
    // volume. Several of these can come to the same disk
    let most = if parity == 0 { 0.25 } else { 0.3 };
    assert!(difference(&after) <= most, "{before:?} became {after:?}");
    if parity == 0 {
        // What counts is the data. A volume that is still more than half used keeps all of its space
        let mut data = [0.0; 8];
        for index in 0..80 {
            for (_, chunk) in scene.chunks(&index.to_string()).await {
                let part = chunk.length as f64 / size as f64;
                chunk.offsets.iter().for_each(|offset| data[offset.shelf.get() as usize - 1] += part);
            }
        }
        assert!(difference(&data) <= 0.12, "{before:?} became {data:?}");
    }
    scene.check(3).await;

    // Then it is over
    let numbers = rounds(&compactor, 300).await;
    let moved: u64 = numbers.iter().map(|numbers| numbers.bytes_moved).sum();
    assert_eq!(moved, 0, "it goes on and on: {:?}", levels(&scene, size).await);
}

#[compio_sim::test]
async fn test_new_nodes_get_their_part_of_the_copies() {
    new_nodes_get_data(0, 2 << 20).await;
}

#[compio_sim::test]
async fn test_new_nodes_get_their_part_of_the_groups() {
    new_nodes_get_data(2, 1 << 20).await;
}

/// A node writes to its solid state disks first, so nothing can be sent to the others.
#[compio_sim::test]
async fn test_nothing_moves_for_a_hard_disk_next_to_a_solid_state_disk() {
    let size = 1 << 20;
    let scene = Scene::with_a_second_disk(5, size, Disk::Hdd).await;
    fill(&scene, 30).await;
    let before = levels(&scene, size).await;
    assert!(before[..4].iter().all(|level| *level > 0.3) && before[4] == 0.0, "{before:?}");
    let (_, compactor) = scene.compactor(options(), 0.0);
    let numbers = rounds(&compactor, 400).await;
    let after = levels(&scene, size).await;
    assert!(after[4] == 0.0 && difference(&after[..4]) < 0.2, "{before:?} became {after:?}");
    let late: u64 = numbers[40..].iter().map(|numbers| numbers.bytes_moved).sum();
    assert_eq!(late, 0, "it goes on and on: {after:?}");
}

/// The node knows better, or the disk has errors.
#[compio_sim::test]
async fn test_moving_ends_if_nothing_gets_to_the_emptier_disk() {
    let size = 1 << 20;
    for (status, parity) in [(ShelfStatus::Online, 0), (ShelfStatus::Online, 2), (ShelfStatus::Failing, 0)] {
        let scene = Scene::with_a_second_disk(7, size, Disk::Ssd).await;
        scene.store.connect().config_set(GROUP_PARITY, parity).await.expect("the store works");
        fill(&scene, 60).await;
        // First without that disk, until all is where it should be
        let second = &scene.nodes()[6];
        second.lose();
        let (_, compactor) = scene.compactor(options(), 0.0);
        rounds(&compactor, 400).await;
        second.status.set(status);
        second.start().await;
        let before = levels(&scene, size).await;
        assert!(before[..6].iter().all(|level| *level > 0.2) && before[6] == 0.0, "{before:?}");

        // So long that each miss counts until the end
        let look_again = Duration::from_secs(3600);
        let (_, compactor) = scene.compactor(CompactorOptions { look_again, ..options() }, 0.0);
        let numbers = rounds(&compactor, 400).await;
        let moved: u64 = numbers.iter().map(|numbers| numbers.bytes_moved).sum();
        // About as much as one group, or as two or three volumes: the first ones show that nothing gets
        // there, and have made another disk fuller
        let most = match (status, parity) {
            (ShelfStatus::Failing, _) => 0,
            (_, 0) => 200 << 10,
            _ => 300 << 10,
        };
        assert!(moved <= most, "{status:?}, {parity}: {moved} bytes were moved for nothing");
        scene.check(3).await;
    }
}

#[compio_sim::test]
async fn test_disks_that_have_grown_get_more() {
    let size = 1 << 20;
    let scene = Scene::with_disks(6, size).await;
    scene.store.connect().config_set(GROUP_PARITY, 0).await.expect("the store works");
    fill(&scene, 60).await;
    let before = levels(&scene, size).await;
    for node in &scene.nodes()[4..] {
        node.size.set(2 * size);
        node.report().await;
    }
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 400).await;
    let after = levels(&scene, size).await;
    assert!(after[4] > before[4] && after[5] > before[5], "{before:?} became {after:?}");
    // What is used, as a volume that a part has left stays as large as it was
    let mut used = [0.0; 6];
    for index in 0..60 {
        for (_, chunk) in scene.chunks(&format!("{index}")).await {
            for offset in chunk.offsets {
                used[offset.shelf.get() as usize - 1] += chunk.length as f64 / size as f64;
            }
        }
    }
    used[4..].iter_mut().for_each(|used| *used /= 2.0);
    // A volume moves only if the new disk doesn't get fuller than the old one, so two can differ
    // by twice as much as the largest: a sixteenth of a disk, and one more chunk
    assert!(difference(&used) <= 2.0 * (64.0 + 20.0) / 1024.0, "{used:?}");
    scene.check(3).await;
}
