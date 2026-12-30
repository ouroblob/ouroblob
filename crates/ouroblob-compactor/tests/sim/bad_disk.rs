//! Disks that change what is on them, and don't tell.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::spawn;
use ouroblob_compactor::Numbers;
use ouroblob_types::ShelfId;

use crate::group::grouped;
use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

#[compio_sim::test]
async fn test_a_volume_that_is_damaged_when_it_is_written_gets_into_no_group() {
    let scene = old_objects(40).await;
    let (hooked, damaged) = (scene.clone(), Rc::new(Cell::new(false)));
    let noted = damaged.clone();
    let after = Hook::new(move |call, shelf| {
        if call != "data_close" || noted.replace(true) {
            return Duration::ZERO;
        }
        let scene = hooked.clone();
        let damage = async move {
            let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one");
            let volumes = node.volumes().await.expect("it runs");
            node.rot(volumes.last().expect("it was just written").key.volume).await;
        };
        spawn(damage).detach();
        SECOND
    });
    let (_, compactor) = scene.compactor_with(options(), RemoteNodes { after, ..scene.client.nodes.clone() });
    rounds(&compactor, 200).await;
    assert!(damaged.get() && !groups(&scene).await.is_empty());
    scene.check(3).await;
}

/// Loses the first volume of a group, and damages others of it at these places.
async fn lose_and_damage(places: &[(usize, u64)]) -> (Rc<Scene>, Vec<Numbers>, ShelfId) {
    let (scene, compactor) = grouped(40).await;
    let group = groups(&scene).await.swap_remove(0);
    let node = |number: usize| {
        let shelf = group.data[number].shelf;
        scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one")
    };
    for (number, position) in places {
        let volume = &group.data[*number];
        // Not in the footer
        node(*number).rot_at(volume.volume, (*position).min(volume.length - 4097)).await;
    }
    node(0).kill();
    node(0).end_session();
    let numbers = rounds(&compactor, 300).await;
    (scene.clone(), numbers, group.data[0].shelf)
}

#[compio_sim::test]
async fn test_a_bad_sector_does_not_keep_a_lost_volume_from_being_restored() {
    let (scene, ..) = lose_and_damage(&[(1, 4096 + 200)]).await;
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_damage_at_two_places_does_not_keep_a_volume_from_being_restored() {
    // Two volumes with parity make up for a lost one and another at each place
    for (first, second) in [(0, 4096 + 20), (4096, 70_000), (4096 + 64, 4096), (20_000, 0)] {
        let (scene, ..) = lose_and_damage(&[(1, first), (2, second)]).await;
        scene.check(3).await;
    }
}

#[compio_sim::test]
async fn test_only_what_is_damaged_twice_is_lost() {
    let (scene, numbers, lost) = lose_and_damage(&[(1, 4096 + 100), (2, 4096 + 100)]).await;
    assert!(numbers.iter().any(|numbers| numbers.problems > 0));
    let mut left = 0;
    for index in 0..40 {
        let object = scene.client.object_get(&index.to_string()).await.expect("it is there");
        for (_, chunk) in scene.client.chunks(&index.to_string(), &object).await.expect("they are there") {
            left += usize::from(chunk.offsets.iter().all(|offset| offset.shelf == lost));
        }
    }
    // The same place in one volume
    assert!(left <= 1, "{left} chunks were not restored");
}
