//! What must not wait until a long round is done.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::spawn;
use compio::time::sleep;
use ouroblob_compactor::CompactorOptions;

use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::node::Node;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::long;
use crate::scene::options;

/// Times that let a round take hours.
fn slow() -> CompactorOptions {
    CompactorOptions {
        max_rate: 4 << 10,
        repair_rate: 4 << 10,
        max_write_time: 3000 * SECOND,
        min_age: 6000 * SECOND,
        look_again: 21600 * SECOND,
        ..options()
    }
}

/// The copies that a new group takes the place of need as much space as two others.
async fn old_copies_are_freed_while_groups_are_made() {
    let scene = old_objects(150).await;
    sleep(6000 * SECOND).await;
    let (_, compactor) = scene.compactor(slow(), 0.0);
    let numbers = compactor.round().await.expect("works");
    assert!(numbers.groups_made > 1 && numbers.volumes_freed > 0, "{numbers}");
    scene.check(3).await;
}

#[test]
fn test_old_copies_are_freed_while_groups_are_made() {
    long("old_copies_are_freed_while_groups_are_made", old_copies_are_freed_while_groups_are_made);
}

/// Three nodes are lost one after the other, and each copy is needed.
async fn copies_are_repaired_while_groups_are_made() {
    let scene = old_objects(150).await;
    sleep(6000 * SECOND).await;
    for index in 0..60 {
        scene.put(&format!("new{index}"), Duration::ZERO).await;
    }
    let is_begun = Rc::new(Cell::new(false));
    let after = {
        let is_begun = is_begun.clone();
        Hook::new(move |call, _| {
            is_begun.set(is_begun.get() || call == "parity_close");
            Duration::ZERO
        })
    };
    let nodes = RemoteNodes { after, ..scene.client.nodes.clone() };
    let (_, compactor) = scene.compactor_with(slow(), nodes);
    let losses = {
        let scene = scene.clone();
        spawn(async move {
            while !is_begun.get() {
                sleep(SECOND).await;
            }
            for node in &scene.nodes()[..3] {
                sleep(300 * SECOND).await;
                node.kill();
                node.end_session();
            }
        })
    };
    let start = Instant::now();
    let mut copies = 0;
    // A group that fails ends a round early
    while start.elapsed() < 1500 * SECOND {
        copies += compactor.round().await.expect("works").copies_made;
        sleep(5 * SECOND).await;
    }
    assert!(copies > 0);
    drop(losses);
    for index in 0..60 {
        scene.read_once(&format!("new{index}"), Duration::ZERO).await;
    }
}

#[test]
fn test_copies_are_repaired_while_groups_are_made() {
    long("copies_are_repaired_while_groups_are_made", copies_are_repaired_while_groups_are_made);
}

/// Two nodes are lost at once, and a third one before all can be repaired.
#[compio_sim::test]
async fn test_what_has_only_one_copy_left_is_repaired_first() {
    let scene = Scene::new(8).await;
    for index in 0..100 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let (_, compactor) =
        scene.compactor(CompactorOptions { max_rate: 16 << 10, repair_rate: 16 << 10, ..options() }, 0.0);
    compactor.round().await.expect("works");
    let work = spawn(async move { compactor.run().await });
    for (index, wait) in [(0, 0), (1, 0), (2, 85)] {
        sleep(wait * SECOND).await;
        scene.nodes()[index].kill();
        scene.nodes()[index].end_session();
    }
    drop(work);
    for index in 0..100 {
        scene.read_once(&format!("{index}"), Duration::ZERO).await;
    }
}

/// Most groups are written anew, for which there may be no room at once.
async fn damaged_groups_are_freed_while_others_are_saved() {
    let scene = old_objects(150).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 200).await;
    let made = groups(&scene).await;
    let before = made.len();
    sleep(6000 * SECOND).await;
    // The node that has volumes of the most groups, as some have only those of a few
    let count = |node: &&Node| {
        made.iter().filter(|group| group.volumes().any(|volume| volume.shelf == node.shelf_id())).count()
    };
    scene.nodes().iter().max_by_key(count).expect("there are some").lose();
    let (_, compactor) = scene.compactor(slow(), 0.0);
    // Until the shelf counts as lost, and all is saved
    let (mut numbers, mut rounds) = (compactor.round().await.expect("works"), 0);
    while numbers.groups_made == 0 && rounds < 10 {
        sleep(31 * SECOND).await;
        numbers = compactor.round().await.expect("works");
        rounds += 1;
    }
    assert!(numbers.groups_made >= before as u64 / 2, "{before}: {numbers}");
    assert!(numbers.groups_freed > 0, "{before}: {numbers}");
    scene.check(3).await;
}

#[test]
fn test_damaged_groups_are_freed_while_others_are_saved() {
    long("damaged_groups_are_freed", damaged_groups_are_freed_while_others_are_saved);
}
