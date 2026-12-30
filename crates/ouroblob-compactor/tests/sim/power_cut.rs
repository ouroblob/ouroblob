//! A machine loses its power, and with it what it has confirmed a moment ago.

use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use futures_util::StreamExt;
use ouroblob_compactor::Nodes;
use ouroblob_types::ShelfId;

use crate::group::rounds;
use crate::node::FLUSH;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

const OLD: u32 = 20;
const NEW: u32 = 40;

/// Returns a scene with objects of which the last [`NEW`] are not on disk yet.
async fn scene(nodes: u64) -> Rc<Scene> {
    let scene = Scene::new(nodes).await;
    for index in 0..OLD + NEW {
        if index == OLD {
            sleep(FLUSH).await;
        }
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    scene
}

async fn cut(scene: &Scene, machines: std::ops::Range<usize>) {
    for node in &scene.nodes()[machines.clone()] {
        node.cut_power().await;
    }
    for node in &scene.nodes()[machines] {
        node.start().await;
    }
}

/// Returns where records list copies that aren't there.
async fn missing(scene: &Scene, name: &str) -> (usize, BTreeSet<ShelfId>) {
    let object = scene.client.object_get(name).await.expect("it is there");
    let (mut missing, mut good) = (0, BTreeSet::new());
    for (_, chunk) in scene.client.chunks(name, &object).await.expect("they are there") {
        for offset in chunk.offsets {
            match scene.client.nodes.chunk_read(offset, chunk.crc32c).await {
                Ok(_) => _ = good.insert(offset.shelf),
                Err(_) => missing += 1,
            }
        }
    }
    (missing, good)
}

/// Two machines at the same moment. An object can be lost, or a part of it, if it was
/// written less than [`FLUSH`] before that and all copies of a chunk were on these two.
/// Nothing else is.
#[compio_sim::test]
async fn test_what_two_power_cuts_at_once_can_take() {
    let scene = Scene::new(5).await;
    // Users are told that an object is there once it has two copies
    scene.client.is_lazy.set(true);
    for index in 0..OLD + NEW {
        if index == OLD {
            // The last copies of the old ones, and all on disk
            sleep(FLUSH * 3).await;
        }
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let mut in_danger = BTreeSet::new();
    let cut_off = [scene.nodes()[0].shelf_id(), scene.nodes()[1].shelf_id()];
    for index in OLD..OLD + NEW {
        let name = format!("{index}");
        let object = scene.client.object_get(&name).await.expect("it is there");
        for (_, chunk) in scene.client.chunks(&name, &object).await.expect("they are there") {
            if chunk.offsets.iter().all(|offset| cut_off.contains(&offset.shelf)) {
                in_danger.insert(index);
            }
        }
    }
    assert!(!in_danger.is_empty());
    cut(&scene, 0..2).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 100).await;
    for index in (0..OLD + NEW).filter(|index| !in_danger.contains(index)) {
        let name = format!("{index}");
        scene.read_once(&name, Duration::ZERO).await;
        let (missing, good) = missing(&scene, &name).await;
        assert!(missing == 0 && good.len() >= 3, "{name}: {missing} are missing, {good:?}");
    }
}

#[compio_sim::test]
async fn test_what_a_power_cut_takes_is_copied_again_soon() {
    // With three nodes, the new copy can only come to where the old one was
    for nodes in [3, 5] {
        let scene = scene(nodes).await;
        let (_, compactor) = scene.compactor(options(), 0.0);
        compactor.round().await.expect("works");
        cut(&scene, 0..1).await;
        let mut taken = 0;
        for index in 0..OLD + NEW {
            taken += missing(&scene, &format!("{index}")).await.0;
        }
        // Its volume may have just been closed
        if taken == 0 {
            continue;
        }
        // Long before the volumes are old
        rounds(&compactor, 30).await;
        scene.check(3).await;
        // Once it is old, a damaged volume is emptied, and that is all
        rounds(&compactor, 200).await;
        let numbers = rounds(&compactor, 100).await;
        assert!(numbers.iter().all(|numbers| numbers.copies_made == 0 && numbers.problems == 0));
        scene.check(3).await;
    }
}

/// Nothing is damaged in such a volume, and only the catalog knows what is missing.
#[compio_sim::test]
async fn test_what_is_missing_at_the_end_of_a_volume_is_copied_again() {
    let scene = scene(4).await;
    let node = &scene.nodes()[0];
    node.cut_short().await;
    node.start().await;
    let mut abandoned = 0;
    for volume in node.volumes().await.expect("it runs") {
        abandoned += usize::from(volume.is_abandoned);
        let mut chunks = scene.client.nodes.chunk_list(volume.key);
        while let Some(chunk) = chunks.next().await {
            chunk.expect("it is not damaged");
        }
    }
    assert_eq!(abandoned, 1);
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 30).await;
    scene.check(3).await;
    // Everybody forgets what is known, and it goes on
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 150).await;
    let left = node.volumes().await.expect("it runs");
    assert!(left.iter().all(|volume| !volume.is_abandoned), "{left:?}");
    scene.check(3).await;
}

/// A crash and all repairs happen while somebody still writes a large object.
#[compio_sim::test]
async fn test_an_object_that_is_committed_after_the_repair_gets_its_copies() {
    // Each node gets a copy
    let scene = Scene::new(3).await;
    let node = &scene.nodes()[0];
    let (_, compactor) = scene.compactor(options(), 0.0);
    let after_the_first_chunks = async {
        node.cut_short().await;
        node.start().await;
        rounds(&compactor, 20).await;
    };
    let written = scene.client.object_put_after("large", Duration::ZERO, after_the_first_chunks).await;
    let etag = written.expect("two copies are there");
    let (taken, good) = missing(&scene, "large").await;
    assert!(taken > 0 && good.len() == 2, "{taken}, {good:?}");
    rounds(&compactor, 60).await;
    assert_eq!(missing(&scene, "large").await.0, 0);
    // The others can go now
    scene.nodes()[1..].iter().for_each(|node| node.lose());
    let object = scene.client.object_get("large").await.expect("it is there");
    let chunks = scene.client.chunks("large", &object).await.expect("they are there");
    scene.client.chunks_check(&chunks, &etag).await.expect("the new copies are good");
}
