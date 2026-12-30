//! Old data goes into groups, and lost volumes are restored.

use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::Groups;
use ouroblob_compactor::Numbers;

use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;
use crate::scene::options;

/// Makes rounds for so many seconds, and returns what they have done.
pub async fn rounds(compactor: &SimCompactor, seconds: u32) -> Vec<Numbers> {
    let mut all = Vec::new();
    for _ in 0..seconds / 5 {
        all.push(compactor.round().await.expect("works"));
        sleep(5 * SECOND).await;
    }
    all
}

pub async fn groups(scene: &Scene) -> Vec<GroupRecord> {
    scene.client.catalog.group_list().await.expect("the store works")
}

/// Returns a scene with old objects.
pub async fn old_objects(objects: u32) -> Rc<Scene> {
    let scene = Scene::new(8).await;
    for index in 0..objects {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    scene.upload("upload").await;
    scene.abort_uploads().await;
    for node in scene.nodes() {
        node.close().await;
    }
    sleep(61 * SECOND).await;
    scene
}

/// Returns a scene where all objects are in groups, and nothing else is left.
pub async fn grouped(objects: u32) -> (Rc<Scene>, SimCompactor) {
    let scene = old_objects(objects).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 150).await;
    (scene, compactor)
}

#[compio_sim::test]
async fn test_old_data_goes_into_groups_with_each_volume_on_another_node() {
    let (scene, compactor) = grouped(40).await;
    let made = groups(&scene).await;
    assert!(!made.is_empty());
    for group in &made {
        assert_eq!((group.data.len(), group.parity.len()), (4, 2));
        let mut shelves: Vec<_> = group.volumes().map(|volume| volume.shelf).collect();
        shelves.sort_unstable();
        shelves.dedup();
        assert_eq!(shelves.len(), 6);
    }
    let offsets = scene.check(3).await;
    let mut in_groups = 0;
    for offset in &offsets {
        in_groups += usize::from(scene.is_grouped(*offset).await);
    }
    // What doesn't fill a group is still there as copies
    assert!(in_groups > 30, "{in_groups} of {}", offsets.len());
    let numbers = rounds(&compactor, 60).await;
    assert!(numbers.iter().all(|numbers| (numbers.groups_made, numbers.problems) == (0, 0)), "{numbers:?}");
}

#[compio_sim::test]
async fn test_a_group_is_deleted_as_a_whole_once_nothing_in_it_is_used() {
    let (scene, compactor) = grouped(40).await;
    for index in 0..40 {
        scene.delete(&format!("{index}")).await;
    }
    scene.delete("upload").await;
    rounds(&compactor, 200).await;
    assert_eq!(groups(&scene).await, []);
    for node in scene.nodes() {
        let volumes = node.volumes().await.expect("it runs");
        assert!(volumes.iter().all(|volume| volume.closed_ms.is_none()), "{volumes:?}");
    }
}

#[compio_sim::test]
async fn test_a_group_that_is_hardly_used_is_written_anew() {
    let (scene, compactor) = grouped(60).await;
    let before = groups(&scene).await;
    for index in 0..60 {
        if index % 4 > 0 {
            scene.delete(&format!("{index}")).await;
        }
    }
    // Together with new data, there is enough for another group
    for index in 100..130 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    rounds(&compactor, 300).await;
    scene.check(3).await;
    let after = groups(&scene).await;
    assert!(before.iter().any(|group| !after.contains(group)), "all are still there");
}

#[compio_sim::test]
async fn test_what_lost_volumes_had_is_restored_into_new_groups() {
    let (scene, compactor) = grouped(40).await;
    let before = groups(&scene).await;
    for index in [0, 1] {
        scene.nodes()[index].kill();
        scene.nodes()[index].end_session();
    }
    rounds(&compactor, 60).await;
    scene.check(3).await;
    rounds(&compactor, 200).await;
    scene.check(3).await;
    let after = groups(&scene).await;
    let lost = [0, 1].map(|index: usize| scene.nodes()[index].shelf_id());
    for group in &after {
        assert!(group.volumes().all(|volume| !lost.contains(&volume.shelf)), "{group:?}");
    }
    let is_degraded = |group: &&GroupRecord| group.volumes().any(|volume| lost.contains(&volume.shelf));
    assert!(before.iter().any(|group| is_degraded(&group)), "nothing was lost");

    // What they have is of no use any more when they are back
    for index in [0, 1] {
        scene.nodes()[index].start().await;
    }
    rounds(&compactor, 200).await;
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_damaged_chunk_is_restored_while_its_group_is_written_anew() {
    let (scene, compactor) = grouped(40).await;
    let group = groups(&scene).await.swap_remove(0);
    let node = |number: usize| {
        let shelf = group.data[number].shelf;
        scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one")
    };
    node(0).rot(group.data[0].volume).await;
    // One that is lost is the reason to write it anew
    node(1).kill();
    node(1).end_session();
    rounds(&compactor, 200).await;
    // Every copy can be read
    scene.check(3).await;
    assert!(!groups(&scene).await.contains(&group));
}
