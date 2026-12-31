//! Groups that lose volumes when there are few nodes, or more than can be restored.

use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::Numbers;
use ouroblob_meta::Cluster;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;

use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;
use crate::scene::options;

/// Returns a scene with old objects in groups, on so many nodes.
async fn grouped_on(nodes: u64, objects: u32) -> (Rc<Scene>, SimCompactor) {
    grouped_in(Scene::new(nodes).await, objects).await
}

/// Writes objects, and puts them into groups.
pub async fn grouped_in(scene: Rc<Scene>, objects: u32) -> (Rc<Scene>, SimCompactor) {
    for index in 0..objects {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    sleep(61 * SECOND).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 200).await;
    assert!(!groups(&scene).await.is_empty());
    (scene, compactor)
}

fn sum(numbers: &[Numbers], of: fn(&Numbers) -> u64) -> u64 {
    numbers.iter().map(of).sum()
}

/// Returns how many groups wait for a node, as the last look at all copies has found.
async fn waiting(scene: &Scene) -> u64 {
    let found = scene.store.connect().compactor_stats().await.expect("works").expect("it has looked");
    found.groups_waiting
}

#[compio_sim::test]
async fn test_only_groups_that_can_not_lose_one_more_become_copies() {
    let (scene, compactor) = grouped_on(6, 60).await;
    let before = groups(&scene).await;
    assert_eq!(waiting(&scene).await, 0);
    scene.nodes()[0].lose();
    let numbers = rounds(&compactor, 400).await;
    assert_eq!(groups(&scene).await, before, "copies take twice the space");
    assert!(sum(&numbers, |round| round.problems) > 0, "nobody is told");
    assert_eq!(waiting(&scene).await, before.len() as u64);

    for index in 1..3 {
        scene.nodes()[index].lose();
        let numbers = rounds(&compactor, 400).await;
        assert!(groups(&scene).await.is_empty(), "one more lost disk takes their data");
        assert!(sum(&numbers, |round| round.copies_made) > 0);
        assert_eq!(waiting(&scene).await, 0);
    }
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_group_that_waits_is_whole_again_once_the_node_is_back() {
    let (scene, compactor) = grouped_on(6, 60).await;
    let before = groups(&scene).await;
    scene.nodes()[0].lose();
    rounds(&compactor, 200).await;
    assert_eq!(waiting(&scene).await, before.len() as u64);
    scene.nodes()[0].start().await;
    rounds(&compactor, 200).await;
    assert_eq!((groups(&scene).await, waiting(&scene).await), (before, 0));
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_group_that_waits_gets_a_volume_on_a_new_node() {
    let scene = Scene::new(7).await;
    scene.nodes()[6].lose();
    let (scene, compactor) = grouped_in(scene, 60).await;
    let lost = &scene.nodes()[0];
    lost.lose();
    rounds(&compactor, 200).await;
    assert!(waiting(&scene).await > 0);
    scene.nodes()[6].start().await;
    rounds(&compactor, 300).await;
    let after = groups(&scene).await;
    assert!(!after.is_empty(), "they became copies");
    assert!(after.iter().all(|group| group.volumes().all(|volume| volume.shelf != lost.shelf_id())));
    assert_eq!(waiting(&scene).await, 0);
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_damaged_group_becomes_copies_if_there_should_be_no_groups() {
    let (scene, compactor) = grouped_on(8, 60).await;
    scene.store.connect().config_set(GROUP_PARITY, 0).await.expect("the store works");
    // One of which little is left, as the rest of it went to a larger one, becomes copies now
    rounds(&compactor, 200).await;
    let before = groups(&scene).await;
    assert!(!before.is_empty());
    assert_eq!(sum(&rounds(&compactor, 100).await, |round| round.copies_made), 0);
    assert_eq!(groups(&scene).await, before, "nothing is wrong with them");

    let shelf = before[0].data[0].shelf;
    let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one");
    node.kill();
    node.end_session();
    let numbers = rounds(&compactor, 400).await;
    assert_eq!(sum(&numbers, |round| round.groups_made), 0);
    assert!(groups(&scene).await.iter().all(|group| group.volumes().all(|volume| volume.shelf != shelf)));
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_group_that_can_not_be_saved_makes_no_new_groups_forever() {
    let scene = old_objects(40).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 200).await;
    // One where the last volume has something, too, which can be saved
    let group = groups(&scene).await.into_iter().max_by_key(|group| group.data[3].length);
    let group = group.expect("there are some");
    for volume in &group.data[..3] {
        let node = scene.nodes().iter().find(|node| node.shelf_id() == volume.shelf).expect("there is one");
        let running = node.running().expect("it runs");
        running.shelf.volume_delete(volume.volume).await.expect("the disk works");
    }
    let mut made = Vec::new();
    for turn in 0..15 {
        // A little new data now and then
        scene.put(&format!("new{turn}"), Duration::ZERO).await;
        for node in scene.nodes() {
            node.close().await;
        }
        made.push(sum(&rounds(&compactor, 100).await, |round| round.groups_made));
    }
    // One for what is left, one that joins it with another small one, and one for the new data
    assert!((1..=3).contains(&made.iter().sum::<u64>()), "{made:?}");
    for turn in 0..15 {
        scene.read_once(&format!("new{turn}"), Duration::ZERO).await;
    }
}

#[compio_sim::test]
async fn test_a_group_that_waits_to_be_deleted_is_not_read_again_and_again() {
    let (scene, _) = grouped_on(8, 60).await;
    let hour = 3600 * SECOND;
    // For that long, nobody can tell whether the lost volume was used
    let rare = CompactorOptions { repair_interval: hour, look_again: hour, ..options() };
    let (_, compactor) = scene.compactor(rare, 0.0);
    rounds(&compactor, 20).await;
    // One with something in its last volume
    let mut volumes = groups(&scene).await.into_iter().map(|group| group.data[3]);
    let shelf = volumes.find(|volume| volume.length > 8192).expect("there is one").shelf;
    let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one");
    node.kill();
    node.end_session();
    rounds(&compactor, 100).await;
    let numbers = rounds(&compactor, 50).await;
    assert_eq!(sum(&numbers, |round| round.volumes_read), 0);
    assert!(groups(&scene).await.iter().any(|group| group.data[3].shelf == shelf), "none has waited");
    scene.check(3).await;
}
