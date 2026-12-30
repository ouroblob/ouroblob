//! One node that fails or hangs doesn't keep the others from being repaired.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::spawn;
use compio::time::sleep;

use crate::group::groups;
use crate::group::rounds;
use crate::losses::grouped_in;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::long;
use crate::scene::options;

async fn put_all(scene: &Scene, objects: std::ops::Range<u32>) {
    for index in objects {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
}

async fn read_all(scene: &Scene, objects: std::ops::Range<u32>) {
    for index in objects {
        scene.read_once(&format!("{index}"), Duration::ZERO).await;
    }
}

/// Adds a node that everybody knows, and nobody can call. It has the most room.
async fn add_dead(scene: &Scene, index: usize) {
    let node = &scene.nodes()[index];
    node.free_bytes.set(2 << 40);
    node.start().await;
    node.kill();
}

/// Loses three of nine nodes one after the other, next to a dead one.
async fn lose_three(is_grouped: bool) {
    let mut scene = Scene::new(10).await;
    scene.nodes()[9].lose();
    if is_grouped {
        scene = grouped_in(scene, 40).await.0;
    } else {
        put_all(&scene, 0..40).await;
    }
    add_dead(&scene, 9).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 20).await;
    for node in &scene.nodes()[..3] {
        node.lose();
        rounds(&compactor, 400).await;
    }
    read_all(&scene, 0..40).await;
}

#[compio_sim::test]
async fn test_a_node_that_fails_does_not_stop_the_repair_of_copies() {
    lose_three(false).await;
}

#[compio_sim::test]
async fn test_a_node_that_fails_does_not_stop_the_repair_of_groups() {
    lose_three(true).await;
}

#[compio_sim::test]
async fn test_a_node_that_fails_does_not_stop_new_groups() {
    let scene = Scene::new(8).await;
    scene.nodes()[7].lose();
    put_all(&scene, 0..60).await;
    for node in scene.nodes() {
        node.close().await;
    }
    add_dead(&scene, 7).await;
    sleep(61 * SECOND).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 600).await;
    assert!(!groups(&scene).await.is_empty());
}

/// The node that fails is only the second choice.
#[compio_sim::test]
async fn test_a_copy_that_was_made_counts_if_the_next_one_fails() {
    let scene = Scene::new(5).await;
    for node in &scene.nodes()[3..] {
        node.lose();
    }
    put_all(&scene, 0..20).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 20).await;
    let good = &scene.nodes()[3];
    good.free_bytes.set(3 << 40);
    good.start().await;
    add_dead(&scene, 4).await;
    for node in &scene.nodes()[..2] {
        node.lose();
    }
    rounds(&compactor, 400).await;
    scene.nodes()[2].lose();
    read_all(&scene, 0..20).await;
}

/// Looks at one node take as long as anybody waits, while others are lost.
async fn hangs() {
    let scene = Scene::new(9).await;
    put_all(&scene, 0..150).await;
    for node in scene.nodes() {
        node.close().await;
    }
    sleep(61 * SECOND).await;
    put_all(&scene, 200..240).await;
    let hangs = Rc::new(Cell::new(false));
    let after = {
        let (hangs, bad) = (hangs.clone(), scene.nodes()[8].shelf_id());
        Hook::new(move |call, shelf| {
            if hangs.get() && shelf == bad && call == "chunk_list" { 60 * SECOND } else { Duration::ZERO }
        })
    };
    let nodes = RemoteNodes { after, ..scene.client.nodes.clone() };
    let (_, compactor) = scene.compactor_with(options(), nodes);
    // Until much was moved, and waits to be deleted
    compactor.round().await.expect("works");
    hangs.set(true);
    scene.nodes()[0].lose();
    let losses = {
        let scene = scene.clone();
        spawn(async move {
            for node in &scene.nodes()[1..3] {
                sleep(300 * SECOND).await;
                node.lose();
            }
        })
    };
    let start = Instant::now();
    while start.elapsed() < 700 * SECOND {
        compactor.round().await.expect("works");
        sleep(5 * SECOND).await;
    }
    drop(losses);
    read_all(&scene, 200..240).await;
}

#[test]
fn test_a_node_that_hangs_does_not_delay_repair() {
    long("hangs", hangs);
}
