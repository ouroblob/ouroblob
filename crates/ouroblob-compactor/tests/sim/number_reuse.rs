//! Volumes whose number another one has now, as their disk was put back to an older state.

use std::rc::Rc;

use ouroblob_compactor::CompactorOptions;

use crate::group::grouped;
use crate::group::groups;
use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

/// Puts another volume in the place of one of a group, with so many of its chunks, but with other
/// data. All that was in the old one must be restored from the others.
async fn is_restored(chunks: usize, options: CompactorOptions) {
    let (scene, compactor): (Rc<Scene>, _) = grouped(40).await;
    drop(compactor);
    let before = groups(&scene).await;
    // The longest of all. One of a small group may have a single chunk, and would stay as long as it is
    let volumes = before.iter().flat_map(|group| group.data.iter().map(move |volume| (group, *volume)));
    let (group, volume) = volumes.max_by_key(|(_, volume)| volume.length).expect("there are some");
    let node = scene.nodes().iter().find(|node| node.shelf_id() == volume.shelf).expect("there is one");
    node.replace(volume.volume, chunks).await;

    // One that knows nothing yet
    let (_, compactor) = scene.compactor(options, 0.0);
    rounds(&compactor, 900).await;
    assert!(!groups(&scene).await.contains(group), "it still lacks a volume");
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_another_volume_with_the_same_number_is_not_part_of_the_group() {
    is_restored(1, options()).await;
}

#[compio_sim::test]
async fn test_other_chunks_at_the_same_places_are_not_taken_for_those_of_the_group() {
    is_restored(usize::MAX, CompactorOptions { compare_interval: 100 * SECOND, ..options() }).await;
}
