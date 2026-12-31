//! What must stay, as something may still need it that isn't seen at once.

use std::cell::Cell;
use std::time::Duration;

use compio::time::sleep;
use futures_util::future::join;
use ouroblob_catalog::GroupRecord;
use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfState;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::WriteFault;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::group::grouped;
use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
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
    // The one with most of the objects that are in no other, as a small one is written anew, and an
    // empty one is deleted
    let mut best: Option<(u64, GroupRecord, Vec<String>)> = None;
    for group in groups(&scene).await {
        let (mut size, mut others) = (0, Vec::new());
        for name in names() {
            let chunks = scene.chunks(&name).await;
            let is_in = |offset: &Offset| group.number_of(offset.shelf, offset.volume).is_some();
            if chunks.iter().flat_map(|(_, chunk)| &chunk.offsets).all(is_in) {
                size += chunks.iter().map(|(_, chunk)| chunk.length).sum::<u64>();
            } else {
                others.push(name);
            }
        }
        if best.as_ref().is_none_or(|(most, ..)| size > *most) {
            best = Some((size, group, others));
        }
    }
    let (size, kept, others) = best.expect("there is one");
    assert!(size > 0, "each object is in several groups");
    // Without all that is somewhere else, the shelves with its parity have nothing else
    for name in others {
        scene.delete(&name).await;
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

/// Whether each volume of a group is there, but for those of one shelf.
async fn assert_whole(scene: &Scene, group: &GroupRecord, but: Option<ShelfId>) {
    for volume in group.volumes().filter(|volume| Some(volume.shelf) != but) {
        let node = scene.nodes().iter().find(|node| node.shelf_id() == volume.shelf);
        let volumes = node.expect("there is one").volumes().await.expect("it runs");
        assert!(volumes.iter().any(|found| found.key.volume == volume.volume), "{volume:?} is gone");
    }
}

/// Another compactor has just made it, and hasn't told the catalog about its chunks yet.
#[compio_sim::test]
async fn test_a_new_group_stays_although_nothing_in_it_is_used_yet() {
    let scene = old_objects(40).await;
    let (closed, store) = (Cell::new(0), scene.store.clone());
    let after = Hook::new(move |call, _| {
        closed.update(|closed| closed + u32::from(call == "parity_close"));
        if call == "parity_close" && closed.get() == 2 {
            // The record of the group, and one for each volume, and then nothing more
            store.fail_write(7, WriteFault::Away);
        }
        Duration::ZERO
    });
    let nodes = RemoteNodes { after, ..scene.client.nodes.clone() };
    let (session, maker) = scene.compactor_with(options(), nodes);
    let others = async {
        let reader = scene.store.connect();
        while reader.record_get("any").await.is_ok() {
            sleep(SECOND / 100).await;
        }
        // Only the one that makes the group is still away
        session.set_away(true);
        scene.store.set_away(false);
        let options =
            CompactorOptions { max_used: 0.0, group_volume: 1 << 30, delete_delay: 5 * SECOND, ..options() };
        let (_, other) = scene.compactor(options, 0.0);
        rounds(&other, 20).await;
        assert_whole(&scene, &groups(&scene).await[0], None).await;
        session.set_away(false);
    };
    join(maker.round(), others).await.0.expect("it goes on");
    rounds(&maker, 100).await;
    scene.check(3).await;
}

/// Nothing is used in the volumes that are there, but the one that is away needs them.
#[compio_sim::test]
async fn test_a_group_stays_while_the_only_volume_that_is_used_is_away() {
    let (scene, _) = grouped(40).await;
    let group = groups(&scene).await.remove(0);
    let places = async |name: &str| {
        let chunks = scene.chunks(name).await;
        let place = |offset: &Offset| group.number_of(offset.shelf, offset.volume);
        chunks.iter().flat_map(|(_, chunk)| &chunk.offsets).map(place).collect::<Vec<_>>()
    };
    // The last one that has something, as the others are looked at before it
    let mut last = None;
    for name in names() {
        last = last.max(places(&name).await.into_iter().max().flatten());
    }
    for name in names() {
        if places(&name).await.iter().any(|place| *place != last) {
            scene.delete(&name).await;
        }
    }
    let used = &group.data[last.expect("something is in the group")];
    assert!(!scene.listed_on(used.shelf).await.is_empty());
    // It writes nothing anew, and waits for long until a shelf counts as lost
    let options =
        CompactorOptions { max_used: 0.0, group_volume: 1 << 30, repair_after: 2000 * SECOND, ..options() };
    let (_, compactor) = scene.compactor(options, 0.0);
    compactor.round().await.expect("works");
    let node = scene.nodes().iter().find(|node| node.shelf_id() == used.shelf).expect("there is one");
    node.kill();
    node.end_session();
    rounds(&compactor, 300).await;
    assert_whole(&scene, &group, Some(used.shelf)).await;
    node.start().await;
    scene.check(3).await;
}
