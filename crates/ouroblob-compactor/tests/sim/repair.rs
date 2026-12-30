//! Missing copies are made.

use std::time::Duration;

use compio::time::sleep;
use ouroblob_types::ShelfId;

use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

const NAMES: [&str; 6] = ["0", "1", "2", "3", "4", "5"];

/// A scene with some objects.
async fn scene(nodes: u64, down: &[usize]) -> std::rc::Rc<Scene> {
    let scene = Scene::new(nodes).await;
    for index in down {
        scene.nodes()[*index].kill();
    }
    for name in NAMES {
        scene.put(name, Duration::ZERO).await;
    }
    scene.upload("6").await;
    scene
}

#[compio_sim::test]
async fn test_copies_that_were_not_written_are_made() {
    let scene = scene(4, &[0, 1]).await;
    assert!(!scene.check(2).await.is_empty());
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    scene.check(2).await;
    for index in [0, 1] {
        scene.nodes()[index].start().await;
    }
    // Until they are asked again
    sleep(121 * SECOND).await;
    let numbers = compactor.round().await.expect("works");
    assert!(numbers.copies_made >= NAMES.len() as u64, "{numbers}");
    scene.check(3).await;
    sleep(31 * SECOND).await;
    let numbers = compactor.round().await.expect("works");
    assert_eq!((numbers.copies_made, numbers.problems), (0, 0), "{numbers}");
}

#[compio_sim::test]
async fn test_what_a_lost_shelf_had_is_copied_once_it_is_away_for_long() {
    let scene = scene(5, &[]).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    let (node, lost) = (&scene.nodes()[0], ShelfId::new(1));
    node.kill();
    node.end_session();
    for _ in 0..5 {
        let numbers = compactor.round().await.expect("works");
        assert_eq!((numbers.copies_made, numbers.problems), (0, 0), "it may come back: {numbers}");
        sleep(5 * SECOND).await;
    }
    for _ in 0..15 {
        compactor.round().await.expect("works");
        sleep(5 * SECOND).await;
    }
    let offsets = scene.check(3).await;
    assert!(offsets.iter().all(|offset| offset.shelf != lost), "{offsets:?}");

    // What it has is of no use any more when it is back
    node.start().await;
    assert!(!node.volumes().await.expect("it runs").is_empty());
    for _ in 0..20 {
        compactor.round().await.expect("works");
        sleep(5 * SECOND).await;
    }
    assert_eq!(node.volumes().await.expect("it runs"), []);
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_lost_copy_is_remembered_as_long_as_there_is_no_other_node() {
    let scene = scene(3, &[]).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    let node = &scene.nodes()[0];
    node.kill();
    node.end_session();
    for _ in 0..20 {
        compactor.round().await.expect("works");
        sleep(5 * SECOND).await;
    }
    node.start().await;
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_no_shelf_gets_two_copies_when_it_comes_back() {
    let scene = scene(3, &[]).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    let node = &scene.nodes()[0];
    node.kill();
    node.end_session();
    for _ in 0..8 {
        compactor.round().await.expect("works");
        sleep(5 * SECOND).await;
    }
    // Now its shelf counts as lost, and the node is there before the shelf is
    node.start().await;
    node.release_shelf().await;
    sleep(31 * SECOND).await;
    let numbers = compactor.round().await.expect("works");
    assert!(numbers.problems > 0 && numbers.copies_made == 0, "{numbers}");
    node.kill();
    node.end_session();
    node.start().await;
    scene.check(3).await;
}
