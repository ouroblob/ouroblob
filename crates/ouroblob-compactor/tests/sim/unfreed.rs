//! What must stay, as something may still need it that isn't seen at once.

use std::time::Duration;

use ouroblob_catalog::GroupRecord;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfState;
use ouroblob_meta::StoredRecord;
use ouroblob_types::Offset;
use ouroblob_types::Uuid;

use crate::group::grouped;
use crate::group::groups;
use crate::group::rounds;
use crate::scene::Scene;
use crate::scene::options;

/// Makes the first record unreadable whose key starts like this, and returns what it was.
async fn spoil(scene: &Scene, prefix: &str) -> StoredRecord {
    let store = scene.store.connect();
    let found = store.record_scan(prefix, &format!("{prefix}~"), 1).await.expect("works").remove(0);
    let version = store.record_put(&found.key, vec![255; 9], Some(found.version)).await.expect("works");
    StoredRecord { version: version.expect("nobody else has changed it"), ..found }
}

/// Returns the names of all objects of `grouped(40)`.
fn names() -> impl Iterator<Item = String> {
    (0..40).map(|index| index.to_string()).chain(["upload".to_owned()])
}

/// Such a record may list data on any shelf. If the shelf is there, its volumes tell so, too: a
/// chunk whose owner can't be read counts as used. If it is away, only the walk can tell.
#[compio_sim::test]
async fn test_no_shelf_is_drained_while_a_record_can_not_be_read() {
    for (prefix, is_away) in [("object:", false), ("object:", true), ("part:", false), ("part:", true)] {
        let scene = Scene::new(5).await;
        for index in 0..5 {
            scene.put(&format!("{index}"), Duration::ZERO).await;
        }
        scene.upload("upload").await;
        let spoiled = spoil(&scene, prefix).await;
        let (_, compactor) = scene.compactor(options(), 0.0);
        compactor.round().await.expect("works");
        let node = &scene.nodes()[0];
        if is_away {
            node.lose();
        }
        node.change_state(ShelfState::Draining).await;
        let numbers = rounds(&compactor, 300).await;
        assert_eq!(node.state().await, ShelfState::Draining, "{prefix} {is_away}");
        assert!(numbers.iter().any(|numbers| numbers.problems > 0), "nobody is told");

        // Once it can be read again, all goes on
        let StoredRecord { key, value, version } = spoiled;
        scene.store.connect().record_put(&key, value.to_vec(), Some(version)).await.expect("works");
        rounds(&compactor, 200).await;
        assert_eq!(node.state().await, ShelfState::Drained, "{prefix} {is_away}");
        node.lose();
        scene.check(3).await;
    }
}

/// A part whose upload and object are gone is in no bucket, so the walk through these doesn't see
/// it. All parts are looked at before that.
#[compio_sim::test]
async fn test_no_shelf_is_drained_while_a_part_of_nothing_can_not_be_read() {
    let scene = Scene::new(4).await;
    let key = format!("part:{}:00001", Uuid::from_u128(1));
    let store = scene.store.connect();
    store.record_put(&key, vec![255; 9], None).await.expect("works").expect("is new");
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    let node = &scene.nodes()[0];
    node.lose();
    node.change_state(ShelfState::Draining).await;
    rounds(&compactor, 300).await;
    assert_eq!(node.state().await, ShelfState::Draining);
}

/// No object lists a volume with parity, but the others of its group need it.
#[compio_sim::test]
async fn test_a_shelf_with_only_parity_is_drained_once_its_group_is_gone() {
    let (scene, compactor) = grouped(40).await;
    // The fullest, as a small one is written anew
    let size = |group: &GroupRecord| group.data.iter().map(|volume| volume.length).sum::<u64>();
    let kept = groups(&scene).await.into_iter().max_by_key(size).expect("there is one");
    // Without all that is somewhere else, the shelves with its parity have nothing else
    for name in names() {
        let chunks = scene.chunks(&name).await;
        let is_kept = |offset: &Offset| kept.number_of(offset.shelf, offset.volume).is_some();
        if !chunks.iter().flat_map(|(_, chunk)| &chunk.offsets).all(is_kept) {
            scene.delete(&name).await;
        }
    }
    let mut waited = 0;
    while groups(&scene).await.len() > 1 {
        assert!(waited < 100, "the others stay: {:#?}", groups(&scene).await);
        rounds(&compactor, 10).await;
        waited += 1;
    }
    assert_eq!(groups(&scene).await[0], kept);

    let shelf = kept.parity[0].shelf;
    let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one");
    node.change_state(ShelfState::Draining).await;
    let mut waited = 0;
    while node.state().await == ShelfState::Draining {
        assert!(waited < 100, "{:?}", scene.listed_on(shelf).await);
        rounds(&compactor, 5).await;
        waited += 1;
    }
    assert_eq!(scene.listed_on(shelf).await, [], "a group has lost a volume");
    node.lose();
    scene.check(3).await;
}

/// Nobody knows then what its volumes are for, and nothing lists those with parity.
#[compio_sim::test]
async fn test_the_volumes_of_a_group_that_can_not_be_read_stay() {
    let (scene, _) = grouped(40).await;
    let made = groups(&scene).await;
    for group in &made {
        spoil(&scene, &format!("group:{}", group.id)).await;
    }
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 400).await;
    for volume in made.iter().flat_map(GroupRecord::volumes) {
        let node = scene.nodes().iter().find(|node| node.shelf_id() == volume.shelf);
        let volumes = node.expect("there is one").volumes().await.expect("it runs");
        assert!(volumes.iter().any(|found| found.key.volume == volume.volume), "{volume:?} is gone");
    }
}
