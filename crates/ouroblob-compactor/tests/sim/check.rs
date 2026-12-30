//! Damage that nobody has noticed is found and repaired.

use std::time::Duration;

use compio::time::sleep;
use ouroblob_catalog::Chunk;
use ouroblob_compactor::CompactorOptions;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::long;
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

/// The header of a chunk is damaged, and nobody knows it when another volume is lost.
async fn damage_is_found_while_a_group_is_saved() {
    let scene = old_objects(40).await;
    let options =
        CompactorOptions { look_again: 6 * 3600 * SECOND, repair_interval: 60 * SECOND, ..options() };
    let (_, compactor) = scene.compactor(options, 0.0);
    rounds(&compactor, 200).await;
    let group = groups(&scene).await.remove(0);
    let (lost, damaged) = (&group.data[0], &group.data[1]);
    rot(&scene, damaged.shelf, damaged.volume, 4096 + 20).await;
    scene.nodes().iter().find(|node| node.shelf_id() == lost.shelf).expect("there is one").lose();
    rounds(&compactor, 1800).await;
    assert!(!groups(&scene).await.contains(&group));
    scene.check(3).await;
}

#[test]
fn test_a_group_that_turns_out_to_be_damaged_is_saved_soon() {
    long("damage_is_found", damage_is_found_while_a_group_is_saved);
}

/// The file system of a node was repaired, and volumes are gone.
#[compio_sim::test]
async fn test_copies_in_volumes_that_are_gone_are_made_again() {
    let scene = Scene::new(5).await;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 60).await;
    let node = scene.nodes()[0].running().expect("it runs");
    for volume in scene.nodes()[0].volumes().await.expect("it runs") {
        node.shelf.volume_delete(volume.key.volume).await.expect("the disk works");
    }
    rounds(&compactor, 200).await;
    scene.check(3).await;
}

/// It still restores the others.
#[compio_sim::test]
async fn test_damage_in_a_volume_that_is_not_used_is_found() {
    let scene = old_objects(60).await;
    // Nothing is moved only because there is little
    let (_, compactor) = scene.compactor(CompactorOptions { max_used: 0.0, ..checking() }, 0.0);
    rounds(&compactor, 200).await;
    let group = groups(&scene).await.into_iter().max_by_key(|group| group.data[3].length);
    let group = group.expect("there is one");
    let volume = group.data[1];
    for index in 0..60 {
        let name = format!("{index}");
        let object = scene.client.object_get(&name).await.expect("it is there");
        let chunks = scene.client.chunks(&name, &object).await.expect("they are there");
        let mut offsets = chunks.iter().flat_map(|(_, chunk)| &chunk.offsets);
        if offsets.any(|offset| (offset.shelf, offset.volume) == (volume.shelf, volume.volume)) {
            scene.delete(&name).await;
        }
    }
    rounds(&compactor, 100).await;
    assert!(groups(&scene).await.contains(&group), "the others are used");
    rot(&scene, volume.shelf, volume.volume, 4096 + 200).await;
    rounds(&compactor, 900).await;
    assert!(!groups(&scene).await.contains(&group), "nobody has noticed");
    scene.check(3).await;
}

async fn make_newer(scene: &Scene, shelf: ShelfId, volume: VolumeId) {
    let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one");
    node.make_newer(volume).await;
}

/// The chunks of all objects, and where the catalog says that they are.
async fn all_chunks(scene: &Scene, objects: u32) -> Vec<Chunk> {
    let mut all = Vec::new();
    for index in 0..objects {
        let name = format!("{index}");
        let object = scene.client.object_get(&name).await.expect("it is there");
        let chunks = scene.client.chunks(&name, &object).await.expect("they are there");
        all.extend(chunks.into_iter().map(|(_, chunk)| chunk));
    }
    all
}

/// It isn't damaged, and whoever takes it for that would make copies again and again.
#[compio_sim::test]
async fn test_copies_that_a_newer_version_has_written_are_left_alone() {
    let scene = Scene::new(3).await;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    sleep(61 * SECOND).await;
    let before = all_chunks(&scene, 20).await;
    let mut volumes = Vec::new();
    for node in scene.nodes() {
        for volume in node.volumes().await.expect("it runs") {
            make_newer(&scene, volume.key.shelf, volume.key.volume).await;
            volumes.push(volume.key);
        }
    }
    let (_, compactor) = scene.compactor(checking(), 0.0);
    let numbers = rounds(&compactor, 600).await;
    assert!(numbers.iter().all(|numbers| numbers.copies_made == 0), "{numbers:?}");
    assert!(numbers.iter().any(|numbers| numbers.problems > 0), "nobody hears of it");
    assert_eq!(all_chunks(&scene, 20).await, before);
    for node in scene.nodes() {
        let left = node.volumes().await.expect("it runs");
        assert!(
            volumes
                .iter()
                .filter(|key| key.shelf == node.shelf_id())
                .all(|key| left.iter().any(|volume| volume.key == *key))
        );
    }
}

#[compio_sim::test]
async fn test_a_group_that_a_newer_version_has_written_is_left_alone() {
    let scene = old_objects(40).await;
    let (_, compactor) = scene.compactor(checking(), 0.0);
    rounds(&compactor, 200).await;
    let (made, before) = (groups(&scene).await, all_chunks(&scene, 40).await);
    for volume in made.iter().flat_map(|group| &group.data).filter(|volume| volume.length > 8192) {
        make_newer(&scene, volume.shelf, volume.volume).await;
    }
    let numbers = rounds(&compactor, 600).await;
    assert!(
        numbers.iter().all(|numbers| (numbers.copies_made, numbers.groups_made) == (0, 0)),
        "{numbers:?}"
    );
    assert_eq!(groups(&scene).await, made);
    assert_eq!(all_chunks(&scene, 40).await, before);
}
