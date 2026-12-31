//! Shelves are emptied, so that their disks can be taken away.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use futures_util::future::join;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Meta;
use ouroblob_meta::ShelfState;
use ouroblob_types::ShelfId;

use crate::group::grouped;
use crate::group::groups;
use crate::group::rounds;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

#[compio_sim::test]
async fn test_a_shelf_is_emptied_while_objects_are_written() {
    let scene = Scene::new(5).await;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    scene.upload("upload").await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    let node = &scene.nodes()[0];
    assert!(!scene.listed_on(node.shelf_id()).await.is_empty());

    // The copies go at once, but the shelf is empty only once no slow writer can come
    let slow = async {
        for index in 0..5 {
            scene.put(&format!("slow{index}"), 25 * SECOND).await;
        }
    };
    let drain = async {
        node.change_state(ShelfState::Draining).await;
        let mut waited = 0;
        while node.state().await == ShelfState::Draining {
            assert!(waited < 60, "{:?}", scene.listed_on(node.shelf_id()).await);
            rounds(&compactor, 5).await;
            waited += 1;
        }
        assert_eq!(scene.listed_on(node.shelf_id()).await, []);
        assert!(waited >= 12, "a new record could still list it after {waited}");
    };
    join(slow, drain).await;
    node.lose();
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_volumes_of_groups_leave_a_shelf() {
    let (scene, compactor) = grouped(40).await;
    let shelf = groups(&scene).await[0].data[0].shelf;
    let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("it is there");
    node.change_state(ShelfState::Draining).await;
    // Nothing has to be restored
    let mut waited = 0;
    while node.state().await == ShelfState::Draining {
        assert!(waited < 60, "{:?}", scene.listed_on(shelf).await);
        rounds(&compactor, 5).await;
        waited += 1;
    }
    assert_eq!(scene.listed_on(shelf).await, []);
    node.lose();
    let numbers = rounds(&compactor, 60).await;
    assert!(numbers.iter().all(|numbers| numbers.copies_made == 0), "{numbers:?}");
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_shelf_that_is_used_again_gets_data_again() {
    let scene = Scene::new(4).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    let node = &scene.nodes()[0];
    for state in [ShelfState::Draining, ShelfState::Drained] {
        for index in 0..5 {
            scene.put(&format!("before{index}"), Duration::ZERO).await;
        }
        node.change_state(ShelfState::Draining).await;
        let is_drained = state == ShelfState::Drained;
        rounds(&compactor, if is_drained { 200 } else { 20 }).await;
        assert_eq!(node.state().await, state);
        node.change_state(ShelfState::Active).await;
        for index in 0..20 {
            scene.put(&format!("{index}"), Duration::ZERO).await;
        }
        rounds(&compactor, 200).await;
        assert_eq!(node.state().await, ShelfState::Active);
        assert!(!scene.listed_on(node.shelf_id()).await.is_empty());
        scene.check(3).await;
    }
}

/// With three nodes there is no other place, so nothing is given up.
#[compio_sim::test]
async fn test_a_shelf_stays_as_long_as_there_is_no_room_elsewhere() {
    let scene = Scene::new(3).await;
    for index in 0..5 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let (_, compactor) = scene.compactor(options(), 0.0);
    let node = &scene.nodes()[0];
    node.change_state(ShelfState::Draining).await;
    let numbers = rounds(&compactor, 200).await;
    assert!(numbers.iter().any(|numbers| numbers.problems > 0), "{numbers:?}");
    assert_eq!(node.state().await, ShelfState::Draining);
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_broken_disk_can_be_taken_out_of_service() {
    let scene = Scene::new(5).await;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    let node = &scene.nodes()[0];
    node.lose();
    node.change_state(ShelfState::Draining).await;
    // Nobody waits until it counts as lost
    rounds(&compactor, 25).await;
    assert_eq!(scene.listed_on(ShelfId::new(1)).await, []);
    rounds(&compactor, 100).await;
    assert_eq!(node.state().await, ShelfState::Drained);
    scene.check(3).await;
}

/// It is used again and drained once more while the compactor waits for an answer.
#[compio_sim::test]
async fn test_a_shelf_that_was_used_in_between_is_not_drained() {
    // At which of the last calls
    for last in 0..4 {
        let scene = Scene::new(4).await;
        let node = &scene.nodes()[0];
        for index in 0..5 {
            scene.put(&format!("before{index}"), Duration::ZERO).await;
        }
        let calls = Rc::new(Cell::new(None::<u32>));
        let counted = calls.clone();
        let after = Hook::new(move |call, shelf| {
            if call != "volume_list" || shelf != ShelfId::new(1) {
                return Duration::ZERO;
            }
            counted.set(counted.get().map(|count| count + 1));
            if counted.get() == Some(last + 1) { 20 * SECOND } else { Duration::ZERO }
        });
        let nodes = RemoteNodes { after, ..scene.client.nodes.clone() };
        let (_, compactor) = scene.compactor_with(options(), nodes);
        node.change_state(ShelfState::Draining).await;
        rounds(&compactor, 30).await;
        sleep(35 * SECOND).await;
        assert_eq!(
            (scene.listed_on(ShelfId::new(1)).await, node.state().await),
            (vec![], ShelfState::Draining)
        );

        // All that is there is old now
        calls.set(Some(0));
        let work = rounds(&compactor, 60);
        let change = async {
            while calls.get() <= Some(last) {
                sleep(SECOND / 10).await;
            }
            node.change_state(ShelfState::Active).await;
            for index in 0..5 {
                scene.put(&format!("{index}"), Duration::ZERO).await;
            }
            node.change_state(ShelfState::Draining).await;
            for _ in 0..30 {
                sleep(SECOND).await;
                let is_drained = node.state().await == ShelfState::Drained;
                assert!(!is_drained || scene.listed_on(ShelfId::new(1)).await.is_empty(), "call {last}");
            }
        };
        join(work, change).await;
        scene.check(3).await;
    }
}

#[compio_sim::test]
async fn test_a_shelf_is_not_drained_before_an_upgrade_is_finished() {
    let scene = Scene::new(4).await;
    let store = scene.store.connect();
    store.config_set(CLUSTER_FORMAT, 1).await.expect("the store works");
    let (_, compactor) = scene.compactor(options(), 0.0);
    let node = &scene.nodes()[0];
    node.change_state(ShelfState::Draining).await;
    rounds(&compactor, 200).await;
    assert_eq!(node.state().await, ShelfState::Draining);
    store.config_set(CLUSTER_FORMAT, 2).await.expect("the store works");
    rounds(&compactor, 60).await;
    assert_eq!(node.state().await, ShelfState::Drained);
}

#[compio_sim::test]
async fn test_a_shelf_is_not_drained_before_its_node_knows() {
    let scene = Scene::new(4).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    let node = &scene.nodes()[0];
    // It can't reach the store, but users reach it, and it has nothing new
    node.set_state(ShelfState::Draining).await;
    rounds(&compactor, 200).await;
    assert_eq!(node.state().await, ShelfState::Draining);
    for index in 0..5 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    rounds(&compactor, 30).await;
    scene.check(3).await;
    node.change_state(ShelfState::Draining).await;
    rounds(&compactor, 200).await;
    assert_eq!(node.state().await, ShelfState::Drained);
}

/// Clients that can't reach the store either go on for a moment with the nodes that they know.
#[compio_sim::test]
async fn test_a_shelf_that_is_away_is_not_drained_while_a_client_may_still_write_to_it() {
    let scene = Scene::new(3).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    let node = &scene.nodes()[0];
    node.set_state(ShelfState::Draining).await;
    node.end_session();
    let put = async {
        sleep(10 * SECOND).await;
        let commit = sleep(29 * SECOND);
        scene.client.object_put_after("late", Duration::ZERO, commit).await.expect("the store is back");
        assert!(!scene.listed_on(node.shelf_id()).await.is_empty());
        assert_eq!(node.state().await, ShelfState::Draining);
    };
    join(rounds(&compactor, 60), put).await;
}

/// A newer version may know whose it is.
#[compio_sim::test]
async fn test_a_shelf_with_a_chunk_that_nobody_here_knows_is_not_drained() {
    let scene = Scene::new(4).await;
    let node = &scene.nodes()[0];
    let data = Bytes::from_static(b"a chunk");
    node.write(Bytes::from_static(b"something:new"), data, true, false).await.expect("works");
    let (_, compactor) = scene.compactor(options(), 0.0);
    node.change_state(ShelfState::Draining).await;
    let numbers = rounds(&compactor, 300).await;
    assert_eq!(node.state().await, ShelfState::Draining);
    assert!(numbers.iter().any(|numbers| numbers.problems > 0), "nobody is told");
}
