//! A new group protects its data at every moment, whatever happens between two steps.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Condition;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::NewObject;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::VolumeKey;
use ouroblob_compactor::VolumeKind;
use ouroblob_meta::WriteFault;
use ouroblob_types::ShelfId;

use crate::client::BUCKET;
use crate::group::grouped;
use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

fn keys(group: &GroupRecord) -> impl Iterator<Item = VolumeKey> {
    group.volumes().map(|volume| VolumeKey { shelf: volume.shelf, volume: volume.volume })
}

/// Whether a node has the volume, and runs.
async fn is_there(scene: &Scene, key: VolumeKey) -> bool {
    let node = scene.nodes().iter().find(|node| node.shelf_id() == key.shelf).expect("there is one");
    node.volumes().await.is_ok_and(|volumes| volumes.iter().any(|volume| volume.key == key))
}

/// The number of volumes with parity that belong to no group.
async fn lonely_parity(scene: &Scene) -> usize {
    let grouped: Vec<_> = groups(scene).await.iter().flat_map(keys).collect();
    let mut lonely = 0;
    for node in scene.nodes() {
        let volumes = node.volumes().await.expect("it runs");
        let parity = volumes.iter().filter(|volume| volume.kind == VolumeKind::Parity);
        lonely += parity.filter(|volume| !grouped.contains(&volume.key)).count();
    }
    lonely
}

/// Nodes that do something else when the last volume of a group is closed. It gets the
/// shelf of a volume with data of that group.
fn nodes(scene: &Scene, then: impl Fn(ShelfId) -> Duration + 'static) -> RemoteNodes {
    let (closed, data) = (Cell::new(0), Cell::new(ShelfId::new(0)));
    let after = Hook::new(move |call, shelf| {
        match call {
            "data_close" => data.set(shelf),
            "parity_close" => closed.set(closed.get() + 1),
            _ => {}
        }
        if call == "parity_close" && closed.get() == 2 { then(data.get()) } else { Duration::ZERO }
    });
    RemoteNodes { after, ..scene.client.nodes.clone() }
}

#[compio_sim::test]
async fn test_a_volume_stays_as_long_as_its_group_is_used() {
    let scene = old_objects(60).await;
    // No group is written anew
    let (_, compactor) = scene.compactor(CompactorOptions { max_used: 0.0, ..options() }, 0.0);
    rounds(&compactor, 150).await;
    let made = groups(&scene).await;
    assert!(!made.is_empty());
    for index in 1..60 {
        scene.delete(&format!("{index}")).await;
    }
    scene.delete("upload").await;
    rounds(&compactor, 200).await;
    let left = groups(&scene).await;
    for key in left.iter().flat_map(keys) {
        assert!(is_there(&scene, key).await, "{key} is gone, but its group isn't");
    }
    let offsets = scene.check(3).await;
    for index in 0..8 {
        scene.nodes()[index].kill();
        scene.read_once("0", Duration::ZERO).await;
        scene.nodes()[index].start().await;
    }
    assert!(left.len() < made.len() || made.len() == 1, "{} of {} are left", left.len(), made.len());
    assert!(!offsets.is_empty());
}

#[compio_sim::test]
async fn test_a_group_that_lost_a_volume_before_it_was_known_is_none() {
    let scene = old_objects(40).await;
    let killed = Rc::new(Cell::new(false));
    let (hooked, noted) = (scene.clone(), killed.clone());
    let nodes = nodes(&scene, move |shelf| {
        hooked.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one").kill();
        noted.set(true);
        Duration::ZERO
    });
    let (_, compactor) = scene.compactor_with(options(), nodes);
    while !killed.get() {
        compactor.round().await.expect("works");
        sleep(5 * SECOND).await;
    }
    for group in groups(&scene).await {
        for key in keys(&group) {
            assert!(is_there(&scene, key).await, "{key} was lost before the group was known");
        }
    }
}

#[compio_sim::test]
async fn test_no_chunk_is_in_a_group_that_is_not_known() {
    // First those that say what the group is, and then those that change the chunks
    for writes in [below(7) as usize, 7 + below(8) as usize] {
        let scene = old_objects(40).await;
        let armed = Rc::new(Cell::new(false));
        let (store, noted) = (scene.store.clone(), armed.clone());
        let nodes = nodes(&scene, move |_| {
            store.fail_write(writes, WriteFault::Away);
            noted.set(true);
            Duration::ZERO
        });
        let (_, compactor) = scene.compactor_with(options(), nodes);
        while !armed.get() {
            compactor.round().await.expect("works");
            sleep(5 * SECOND).await;
        }
        assert!(!scene.store.clear_fault(), "there were fewer than {writes} writes");
        scene.store.set_away(false);
        // Each chunk still has all its copies, or a group that is found
        scene.check(3).await;
        for group in groups(&scene).await {
            for key in keys(&group) {
                assert!(is_there(&scene, key).await);
            }
        }
        let (_, next) = scene.compactor(options(), 0.0);
        rounds(&next, 250).await;
        scene.check(3).await;
        assert_eq!(lonely_parity(&scene).await, 0);
    }
}

#[compio_sim::test]
async fn test_a_compactor_that_was_paused_makes_no_group() {
    let scene = old_objects(40).await;
    let paused = Rc::new(Cell::new(false));
    let noted = paused.clone();
    let nodes = nodes(&scene, move |_| {
        noted.set(true);
        31 * SECOND
    });
    // One group after the other
    let options = CompactorOptions { max_memory: 0, ..options() };
    let (_, compactor) = scene.compactor_with(options, nodes);
    while !paused.get() {
        compactor.round().await.expect("works");
        assert_eq!(groups(&scene).await, []);
        sleep(5 * SECOND).await;
    }
    scene.check(3).await;
    rounds(&compactor, 250).await;
    assert!(!groups(&scene).await.is_empty(), "the next one is");
    assert_eq!(lonely_parity(&scene).await, 0);
}

/// Nothing in the group was used when it was looked at once. Then a disk is lost, and somebody
/// uses a chunk on it again: only the group can restore that.
#[compio_sim::test]
async fn test_a_group_stays_while_it_could_restore_a_lost_volume_that_is_used_again() {
    let (scene, compactor) = grouped(60).await;
    let names: Vec<_> = (0..60).map(|index| index.to_string()).chain(["upload".to_owned()]).collect();
    // An object with a single chunk
    let mut found = None;
    for name in &names[..60] {
        let object = scene.client.object_get(name).await.expect("it is there");
        let chunks = scene.client.chunks(name, &object).await.expect("nobody deletes it");
        if let [(_, chunk)] = &chunks[..]
            && scene.is_grouped(chunk.offsets[0]).await
        {
            found = Some((name, object, chunk.clone()));
            break;
        }
    }
    let (name, object, chunk) = found.expect("there are many");
    for name in &names {
        scene.delete(name).await;
    }
    compactor.round().await.expect("works");
    let node = scene.nodes().iter().find(|node| node.shelf_id() == chunk.offsets[0].shelf);
    let node = node.expect("a node has it");
    node.kill();
    node.end_session();
    let again = NewObject {
        size: object.size,
        etag: object.etag.clone(),
        chunks: vec![chunk],
        ..NewObject::default()
    };
    scene.client.catalog.object_commit(BUCKET, name, again, Condition::None).await.expect("works");
    scene.set(name, Some(object.etag));
    rounds(&compactor, 300).await;
    scene.check(3).await;

    // Once nobody uses it any more, all of it goes away
    scene.delete(name).await;
    rounds(&compactor, 400).await;
    assert_eq!(groups(&scene).await, []);
}

/// Polls the work only while it isn't held, as a process on a machine that is suspended.
async fn held<T>(is_held: Rc<Cell<bool>>, work: impl Future<Output = T>) -> T {
    let mut work = pin!(work);
    poll_fn(|cx| if is_held.get() { Poll::Pending } else { work.as_mut().poll(cx) }).await
}

/// The group is there, and the store fails when the first chunk should move into it. While that
/// is tried again, the machine is suspended for so long that another compactor deletes the group.
#[compio_sim::test]
async fn test_no_chunk_moves_into_a_group_that_was_deleted_meanwhile() {
    let scene = old_objects(60).await;
    let (is_made, is_held) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(false)));
    let (store, made) = (scene.store.clone(), is_made.clone());
    let nodes = nodes(&scene, move |_| {
        if !made.replace(true) {
            // The record of the group, and one for each of its volumes
            store.fail_write(7, WriteFault::Away);
        }
        Duration::ZERO
    });
    let (_, first) = scene.compactor_with(options(), nodes);
    // It makes no groups, and moves nothing
    let deletes_only = CompactorOptions { group_volume: 1 << 40, max_used: 0.0, ..options() };
    let (_, second) = scene.compactor(deletes_only, 0.0);
    let others = async {
        while !is_made.get() {
            sleep(Duration::from_millis(10)).await;
        }
        sleep(Duration::from_millis(200)).await;
        is_held.set(true);
        scene.store.set_away(false);
        assert_eq!(groups(&scene).await.len(), 1);
        rounds(&second, 200).await;
        assert!(groups(&scene).await.is_empty(), "nothing is in it");
        is_held.set(false);
        // Wakes the one that was held
        sleep(Duration::from_millis(1)).await;
    };
    let work = async {
        while !is_made.get() {
            _ = first.round().await;
        }
    };
    futures_util::future::join(held(is_held.clone(), work), others).await;
    scene.check(3).await;
}

/// Volumes have no names before they are closed, so a list from before lacks them.
#[compio_sim::test]
async fn test_a_group_that_is_made_during_a_look_has_lost_nothing() {
    let scene = old_objects(150).await;
    // Each look takes about as long as some groups
    let after = Hook::new(|call, _| if call == "volume_list" { 2 * SECOND } else { Duration::ZERO });
    let nodes = RemoteNodes { after, ..scene.client.nodes.clone() };
    let often = CompactorOptions { repair_interval: SECOND, max_used: 0.0, ..options() };
    let full = often.group_volume * 4;
    let (_, compactor) = scene.compactor_with(often, nodes);
    let seen = Rc::new(RefCell::new(BTreeMap::new()));
    let watch = spawn({
        let (scene, seen) = (scene.clone(), seen.clone());
        async move {
            loop {
                let now = groups(&scene).await;
                seen.borrow_mut().extend(now.into_iter().map(|group| (group.id, group)));
                sleep(SECOND / 10).await;
            }
        }
    });
    rounds(&compactor, 300).await;
    drop(watch);
    // Only small ones join others
    let left = groups(&scene).await;
    let large =
        |group: &&GroupRecord| group.data.iter().map(|volume| volume.length).sum::<u64>() > full * 3 / 4;
    let seen = seen.take();
    assert!(seen.values().filter(large).count() > 5);
    let gone = seen.values().filter(large).filter(|group| !left.contains(group)).count();
    assert_eq!(gone, 0, "{gone} groups were written anew");
    scene.check(3).await;
}
