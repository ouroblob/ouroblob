//! Data moves to emptier disks.

use std::rc::Rc;
use std::time::Duration;

use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;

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
    // The smaller disk has room for 16 volumes, and a part of each volume isn't used
    assert!(difference(&after) <= 0.2, "{before:?} became {after:?}");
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
    let scene = Scene::with_a_hard_disk(5, size).await;
    for index in 0..30 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    let before = levels(&scene, size).await;
    assert!(before[..4].iter().all(|level| *level > 0.3) && before[4] == 0.0, "{before:?}");
    let (_, compactor) = scene.compactor(options(), 0.0);
    let numbers = rounds(&compactor, 400).await;
    let after = levels(&scene, size).await;
    assert!(after[4] == 0.0 && difference(&after[..4]) < 0.2, "{before:?} became {after:?}");
    let late: u64 = numbers[40..].iter().map(|numbers| numbers.bytes_moved).sum();
    assert_eq!(late, 0, "it goes on and on: {after:?}");
}
