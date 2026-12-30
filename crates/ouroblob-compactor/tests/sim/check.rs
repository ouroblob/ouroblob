//! Damage that nobody has noticed is found and repaired.

use std::time::Duration;

use compio::time::sleep;
use ouroblob_compactor::CompactorOptions;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

pub fn checking() -> CompactorOptions {
    CompactorOptions { check_interval: 200 * SECOND, ..options() }
}

async fn rot(scene: &Scene, shelf: ShelfId, volume: VolumeId, position: u64) {
    let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one");
    node.rot_at(volume, position).await;
}

#[compio_sim::test]
async fn test_a_bad_sector_in_a_group_is_repaired() {
    let scene = old_objects(40).await;
    let (_, compactor) = scene.compactor(checking(), 0.0);
    rounds(&compactor, 200).await;
    let before = groups(&scene).await;
    // One with data, and one with parity
    let (data, parity) = (&before[0].data[1], &before[1].parity[0]);
    rot(&scene, data.shelf, data.volume, 4096 + 200).await;
    rot(&scene, parity.shelf, parity.volume, 4096 + 200).await;
    rounds(&compactor, 600).await;
    let after = groups(&scene).await;
    assert!(before[..2].iter().all(|group| !after.contains(group)), "a damaged group is left");
    assert!(before[2..].iter().all(|group| after.contains(group)), "nothing is wrong with the others");
    scene.check(3).await;
}

/// There are too few nodes for groups, and none for another copy.
#[compio_sim::test]
async fn test_a_bad_copy_is_replaced() {
    let scene = Scene::new(3).await;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    sleep(61 * SECOND).await;
    let volume = scene.nodes()[0].volumes().await.expect("it runs")[0];
    for position in [100, 4096 + 200] {
        rot(&scene, volume.key.shelf, volume.key.volume, position).await;
    }
    let (_, compactor) = scene.compactor(checking(), 0.0);
    rounds(&compactor, 600).await;
    scene.check(3).await;
    let volumes = scene.nodes()[0].volumes().await.expect("it runs");
    assert!(volumes.iter().all(|left| left.key != volume.key), "the damaged volume is left");
}
