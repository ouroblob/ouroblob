//! Disks that move to nodes with other copies of the same data.

use std::collections::BTreeSet;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::rand::below;
use futures_util::future::join;
use ouroblob_meta::Cluster;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::group::grouped;
use crate::group::groups;
use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

/// Returns the node that has a shelf now.
fn owner(scene: &Scene, shelf: ShelfId) -> NodeId {
    let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf);
    node.expect("there is such a shelf").owner.get()
}

/// Stops a node, and puts its disk into another one.
async fn move_disk(scene: &Scene, from: usize, to: usize) {
    let nodes = scene.nodes();
    nodes[from].close().await;
    nodes[from].lose();
    nodes[from].owner.set(nodes[to].id);
    nodes[from].start().await;
}

/// Counts the chunks of so many objects that have several copies on one node.
async fn sharing(scene: &Scene, objects: u32) -> u64 {
    let mut sharing = 0;
    for index in 0..objects {
        for (_, chunk) in scene.chunks(&format!("{index}")).await {
            let nodes: BTreeSet<_> = chunk.offsets.iter().map(|offset| owner(scene, offset.shelf)).collect();
            sharing += u64::from(nodes.len() < chunk.offsets.len());
        }
    }
    sharing
}

/// Returns how many chunks and groups share a node, as people are told.
async fn told(scene: &Scene) -> (u64, u64) {
    let found = scene.store.connect().compactor_stats().await.expect("works").expect("it has looked");
    (found.chunks_sharing, found.groups_sharing)
}

#[compio_sim::test]
async fn test_copies_leave_a_node_that_has_got_a_disk_with_others() {
    let scene = Scene::new(5).await;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    move_disk(&scene, 0, 1).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 300).await;
    assert_eq!(sharing(&scene, 20).await, 0, "chunks have two copies on one node, and nobody says so");
    assert_eq!(told(&scene).await, (0, 0));
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_volumes_of_a_group_leave_a_node_that_has_got_a_disk_with_another() {
    let (scene, compactor) = grouped(40).await;
    let group = groups(&scene).await.remove(0);
    let index = |shelf: ShelfId| shelf.get() as usize - 1;
    move_disk(&scene, index(group.data[0].shelf), index(group.data[1].shelf)).await;
    rounds(&compactor, 400).await;
    for group in groups(&scene).await {
        let nodes: BTreeSet<_> = group.volumes().map(|volume| owner(&scene, volume.shelf)).collect();
        assert_eq!(nodes.len(), group.volumes().count(), "two volumes of a group are on one node");
    }
    assert_eq!(told(&scene).await.1, 0);
    scene.check(3).await;
}

/// Without another node, people are told, and nothing is read or written for it in each round.
#[compio_sim::test]
async fn test_copies_stay_on_one_node_if_there_is_no_other() {
    let scene = Scene::new(3).await;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    move_disk(&scene, 0, 1).await;
    let expected = sharing(&scene, 20).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 100).await;
    assert!(expected > 0);
    assert_eq!(told(&scene).await, (expected, 0));
    let written: u64 = rounds(&compactor, 200).await.iter().map(|n| n.bytes_moved + n.copies_made).sum();
    assert_eq!((written, told(&scene).await), (0, (expected, 0)));
    scene.check(3).await;
}

/// Each chunk keeps all its copies, wherever the disk is at that moment.
#[compio_sim::test]
async fn test_a_disk_moves_back_and_forth_while_copies_leave_it() {
    let scene = Scene::new(5).await;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let (_, compactor) = scene.compactor(options(), 0.02);
    let moves = async {
        for turn in 0..6 {
            sleep(SECOND * below(40) as u32).await;
            move_disk(&scene, 0, turn % 2).await;
        }
    };
    join(rounds(&compactor, 300), moves).await;
    rounds(&compactor, 200).await;
    assert_eq!(sharing(&scene, 20).await, 0);
    scene.check(3).await;
}
