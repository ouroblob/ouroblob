//! Nodes in several zones, of which one can be lost.

use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use ouroblob_catalog::GroupRecord;
use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::Cluster;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfState;
use ouroblob_metrics::Page;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::group::groups;
use crate::group::rounds;
use crate::node::Node;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;
use crate::scene::options;

const THREE: [&str; 9] = ["a", "b", "c", "a", "b", "c", "a", "b", "a"];

/// Returns a scene with old objects.
async fn old_objects(zones: &[&str], objects: u32) -> Rc<Scene> {
    let scene = Scene::in_zones(zones).await;
    write_old(&scene, "", objects).await;
    scene
}

/// Writes more objects, and waits until they are old.
async fn write_old(scene: &Scene, prefix: &str, objects: u32) {
    for index in 0..objects {
        scene.put(&format!("{prefix}{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    sleep(61 * SECOND).await;
}

fn nodes_in<'a>(scene: &'a Scene, zone: &'a str) -> impl Iterator<Item = &'a Node> {
    scene.nodes().iter().filter(move |node| *node.zone.borrow() == zone)
}

/// Ends all nodes of a zone.
fn zone_kill(scene: &Scene, zone: &str) {
    for node in nodes_in(scene, zone) {
        node.kill();
        node.end_session();
    }
}

async fn zone_start(scene: &Scene, zone: &str) {
    for node in nodes_in(scene, zone) {
        node.start().await;
    }
}

/// Returns the most of these shelves that are in the same zone.
fn most_in_zone(scene: &Scene, shelves: impl Iterator<Item = ShelfId>) -> usize {
    let zone = |shelf: ShelfId| scene.nodes()[shelf.get() as usize - 1].zone.borrow().clone();
    let zones: Vec<_> = shelves.map(zone).collect();
    zones.iter().map(|zone| zones.iter().filter(|other| *other == zone).count()).max().expect("it has some")
}

/// Checks that everything is there, and that all have so many copies in the same zone at most.
async fn check_copies(scene: &Scene, most: usize) {
    let offsets = scene.check(3).await;
    for copies in offsets.chunks(3) {
        assert_eq!(most_in_zone(scene, copies.iter().map(|offset| offset.shelf)), most, "{copies:?}");
    }
}

/// Checks that there are groups, and how many of their volumes are in the same zone at most.
async fn check_groups(scene: &Scene, most: usize) {
    let made = groups(scene).await;
    assert!(!made.is_empty());
    for group in &made {
        assert_eq!(most_in_zone(scene, group.volumes().map(|volume| volume.shelf)), most, "{group:?}");
    }
}

/// Reads everything while each of the zones is gone, one after the other.
async fn check_without_each(scene: &Scene, zones: &[&str], objects: impl Iterator<Item = String> + Clone) {
    for zone in zones {
        nodes_in(scene, zone).for_each(Node::kill);
        for name in objects.clone() {
            scene.read_once(&name, Duration::ZERO).await;
        }
        zone_start(scene, zone).await;
    }
}

#[compio_sim::test]
async fn test_no_zone_has_more_volumes_of_a_group_than_can_be_lost() {
    let scene = old_objects(&THREE, 60).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 150).await;
    check_groups(&scene, 2).await;
    scene.check(3).await;
    check_without_each(&scene, &["a", "b", "c"], (0..60).map(|index| index.to_string())).await;
}

#[compio_sim::test]
async fn test_two_zones_share_a_group_evenly_if_that_is_wanted() {
    let scene = old_objects(&["a", "a", "a", "a", "a", "b", "b", "b"], 60).await;
    let options = CompactorOptions { zone_safe_groups: false, ..options() };
    let (_, compactor) = scene.compactor(options, 0.0);
    rounds(&compactor, 150).await;
    check_groups(&scene, 3).await;
}

#[compio_sim::test]
async fn test_new_groups_wait_for_a_zone_that_is_away() {
    let scene = old_objects(&THREE, 60).await;
    // Nobody expects it back after a day, which is what this is here
    let (_, compactor) = scene.compactor(CompactorOptions { min_age: 200 * SECOND, ..options() }, 0.0);
    compactor.round().await.expect("works");
    zone_kill(&scene, "c");
    sleep(150 * SECOND).await;
    let numbers = rounds(&compactor, 30).await;
    assert!(numbers.iter().any(|round| round.problems > 0), "nobody is told");
    assert_eq!(groups(&scene).await, []);
    zone_start(&scene, "c").await;
    rounds(&compactor, 200).await;
    check_groups(&scene, 2).await;
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_copies_move_when_nodes_get_zones() {
    let scene = Scene::new(9).await;
    let count = 30;
    for index in 0..count {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for (node, zone) in scene.nodes().iter().zip(THREE) {
        node.kill();
        node.zone.replace(zone.to_owned());
        node.start().await;
    }
    // They are so young that they are in no groups
    let (_, compactor) = scene.compactor(CompactorOptions { min_age: 3600 * SECOND, ..options() }, 0.0);
    let numbers = rounds(&compactor, 200).await;
    assert!(numbers.iter().map(|round| round.bytes_moved).sum::<u64>() > 0);
    check_copies(&scene, 1).await;
    let numbers = rounds(&compactor, 200).await;
    assert_eq!(numbers.iter().map(|round| round.bytes_moved).sum::<u64>(), 0, "it goes on forever");
    check_without_each(&scene, &["a", "b", "c"], (0..count).map(|index| index.to_string())).await;
}

#[compio_sim::test]
async fn test_missing_copies_go_to_other_zones_and_back() {
    let scene = Scene::in_zones(&THREE).await;
    for index in 0..30 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let (_, compactor) = scene.compactor(CompactorOptions { min_age: 3600 * SECOND, ..options() }, 0.0);
    compactor.round().await.expect("works");
    zone_kill(&scene, "c");
    rounds(&compactor, 200).await;
    check_copies(&scene, 2).await;
    zone_start(&scene, "c").await;
    rounds(&compactor, 200).await;
    check_copies(&scene, 1).await;
}

#[compio_sim::test]
async fn test_groups_move_when_nodes_get_zones() {
    let scene = old_objects(&["a", "a", "a", "a", "a", "a", "b", "b", "c", "c"], 60).await;
    // The nodes of the other zones are not there yet
    ["b", "c"].iter().for_each(|zone| zone_kill(&scene, zone));
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 300).await;
    check_groups(&scene, 6).await;
    for zone in ["b", "c"] {
        zone_start(&scene, zone).await;
    }
    rounds(&compactor, 400).await;
    check_groups(&scene, 2).await;
    let numbers = rounds(&compactor, 100).await;
    assert_eq!(numbers.iter().map(|round| round.groups_made).sum::<u64>(), 0, "it goes on forever");
    scene.check(3).await;
    check_without_each(&scene, &["a", "b", "c"], (0..60).map(|index| index.to_string())).await;
}

/// Writes, replaces and deletes objects while compactors work and die, and loses a zone in
/// between. It comes back later with what it had, or never.
#[compio_sim::test]
async fn test_a_zone_is_lost_while_clients_write() {
    let scene = old_objects(&THREE, 30).await;
    scene.client.is_lazy.set(chance(0.5));
    let compactors = scene.spawn_compactors(options(), 0.01);
    let zone = ["a", "b", "c"][below(3) as usize];
    let lose = async {
        sleep(SECOND * below(600) as u32).await;
        zone_kill(&scene, zone);
        if chance(0.5) {
            sleep(SECOND * below(600) as u32).await;
            zone_start(&scene, zone).await;
        }
    };
    let names: Vec<_> = (0..6).map(|index| format!("new{index}")).collect();
    let write = join_all(names.iter().map(|name| scene.write(name, 10)));
    let read = join_all(["1", "2", "new1"].map(|name| scene.read(name)));
    select(pin!(join(write, lose)), pin!(read)).await;
    drop(compactors);

    scene.abort_uploads().await;
    scene.client.is_lazy.set(false);
    sleep(60 * SECOND).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 600).await;
    scene.check(3).await;
}

/// Volumes with copies of the same chunks are emptied at the same time, and only one zone has
/// room.
#[compio_sim::test]
async fn test_two_copies_never_move_into_the_same_zone() {
    let scene = Scene::in_zones(&["a", "b", "c", "d", "d"]).await;
    let (full, empty) = scene.nodes().split_at(3);
    empty.iter().for_each(Node::lose);
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for index in 1..20 {
        scene.delete(&format!("{index}")).await;
    }
    for node in full {
        node.close().await;
        node.free_bytes.set(0);
        node.kill();
    }
    for node in scene.nodes() {
        node.start().await;
    }
    sleep(61 * SECOND).await;
    // Also a volume that is full of the only object that is left
    let (_, compactor) = scene.compactor(CompactorOptions { max_used: 1.01, ..options() }, 0.0);
    for _ in 0..20 {
        rounds(&compactor, 5).await;
        check_copies(&scene, 1).await;
    }
    let left = scene.check(3).await;
    assert!(left.iter().any(|offset| offset.shelf.get() > 3), "nothing has moved");
}

/// Returns what the metrics of a compactor say.
fn metric(compactor: &SimCompactor, name: &str) -> usize {
    let mut page = Page::default();
    compactor.metrics(&mut page);
    let page = page.into_text();
    let line = page.lines().find_map(|line| line.strip_prefix(&format!("{name} ")));
    line.and_then(|value| value.parse().ok()).unwrap_or_else(|| panic!("no {name} in\n{page}"))
}

/// Starts a compactor that works until the test ends.
fn work(scene: &Scene, options: CompactorOptions) -> Rc<SimCompactor> {
    let compactor = Rc::new(scene.compactor(options, 0.0).1);
    let worker = compactor.clone();
    spawn(async move { worker.run().await }).detach();
    compactor
}

#[compio_sim::test]
async fn test_the_metrics_say_which_groups_a_zone_or_some_nodes_would_take_along() {
    let scene = old_objects(&["a", "a", "a", "a", "a", "a", "b", "b", "c", "c"], 60).await;
    // All groups are in one zone, as the others are not there yet
    ["b", "c"].iter().for_each(|zone| zone_kill(&scene, zone));
    let compactor = work(&scene, options());
    sleep(300 * SECOND).await;
    let made = groups(&scene).await.len();
    assert!(made > 0);
    assert_eq!(metric(&compactor, "ouroblob_groups_unsafe"), made);
    assert_eq!(metric(&compactor, "ouroblob_shelves_away"), 4);
    assert_eq!(metric(&compactor, "ouroblob_groups_unreadable"), 0);
    for zone in ["b", "c"] {
        zone_start(&scene, zone).await;
    }
    sleep(900 * SECOND).await;
    for name in ["ouroblob_groups_unsafe", "ouroblob_shelves_away", "ouroblob_groups_unreadable"] {
        assert_eq!(metric(&compactor, name), 0, "{name}");
    }

    // Each group can lose two
    scene.nodes()[7].lose();
    for _ in 0..100 {
        sleep(SECOND).await;
        assert_eq!(metric(&compactor, "ouroblob_groups_unreadable"), 0);
    }
    scene.nodes()[7].start().await;
    sleep(200 * SECOND).await;

    // Each group has two volumes in each zone. With one zone and half of another, most lose more
    // than two
    let (left, lost) = (&scene.nodes()[3..8], [0, 1, 2, 8, 9]);
    lost.iter().for_each(|index| scene.nodes()[*index].lose());
    sleep(200 * SECOND).await;
    let is_lost = |group: &GroupRecord| {
        let here = |shelf: ShelfId| left.iter().any(|node| node.shelf_id() == shelf);
        group.volumes().filter(|volume| !here(volume.shelf)).count() > group.parity.len()
    };
    let unreadable = groups(&scene).await.iter().filter(|group| is_lost(group)).count();
    assert!(unreadable > 0);
    assert_eq!(metric(&compactor, "ouroblob_groups_unreadable"), unreadable);
    assert_eq!(metric(&compactor, "ouroblob_shelves_away"), 5);
}

#[compio_sim::test]
async fn test_the_metrics_say_which_chunks_are_in_one_zone() {
    let scene = Scene::in_zones(&["a", "a", "a", "b", "c"]).await;
    ["b", "c"].iter().for_each(|zone| zone_kill(&scene, zone));
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let count = scene.check(3).await.len() / 3;
    let compactor = work(&scene, CompactorOptions { min_age: 24 * 3600 * SECOND, ..options() });
    sleep(100 * SECOND).await;
    assert_eq!(metric(&compactor, "ouroblob_chunks_in_one_zone"), count);
    for zone in ["b", "c"] {
        zone_start(&scene, zone).await;
    }
    sleep(300 * SECOND).await;
    assert_eq!(metric(&compactor, "ouroblob_chunks_in_one_zone"), 0);
}

/// Without zones, everybody knows that all is in one place.
#[compio_sim::test]
async fn test_a_single_zone_is_no_risk() {
    let scene = old_objects(&[""; 8], 40).await;
    let compactor = work(&scene, options());
    sleep(300 * SECOND).await;
    assert!(!groups(&scene).await.is_empty());
    for name in ["ouroblob_groups_unsafe", "ouroblob_chunks_in_one_zone"] {
        assert_eq!(metric(&compactor, name), 0, "{name}");
    }
}

/// What the compactor has told the cluster when it last looked at all copies.
async fn keeps_copies(scene: &Scene) -> bool {
    let stats = scene.store.connect().compactor_stats().await.expect("the store works");
    stats.expect("it has looked at them").keeps_copies
}

#[compio_sim::test]
async fn test_old_data_in_two_zones_stays_as_copies() {
    let scene = old_objects(&["a", "a", "a", "a", "b", "b", "b", "b"], 60).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 200).await;
    assert_eq!(groups(&scene).await, []);
    assert!(keeps_copies(&scene).await, "nobody is told");
    check_copies(&scene, 2).await;
    check_without_each(&scene, &["a", "b"], (0..60).map(|index| index.to_string())).await;

    // Half of it is deleted, and its space comes back all the same
    for index in 0..30 {
        scene.delete(&format!("{index}")).await;
    }
    let numbers = rounds(&compactor, 300).await;
    assert!(numbers.iter().map(|round| round.volumes_freed).sum::<u64>() > 0);
    check_copies(&scene, 2).await;
}

#[compio_sim::test]
async fn test_old_data_in_one_zone_goes_into_groups() {
    let scene = old_objects(&["a"; 8], 60).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 200).await;
    check_groups(&scene, 6).await;
    assert!(!keeps_copies(&scene).await);
}

/// The groups are there before the nodes get two zones, which is too few to make them safe.
#[compio_sim::test]
async fn test_groups_stay_groups_when_nodes_get_two_zones() {
    let scene = old_objects(&[""; 8], 60).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 300).await;
    let before = groups(&scene).await;
    assert!(!before.is_empty());
    for (index, node) in scene.nodes().iter().enumerate() {
        node.kill();
        node.zone.replace(["a", "b"][index % 2].to_owned());
        node.start().await;
    }
    rounds(&compactor, 300).await;
    assert_eq!(groups(&scene).await, before, "they were unpacked, or moved for nothing");
    assert!(keeps_copies(&scene).await);
    scene.check(3).await;
}

/// A group that has lost volumes with the zone is still written anew as a group, and not as
/// copies, for which there may be no room.
#[compio_sim::test]
async fn test_groups_stay_groups_when_a_zone_goes_away_for_good() {
    let scene = old_objects(&["a", "b", "c", "a", "b", "c", "a", "b", "c"], 60).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 200).await;
    check_groups(&scene, 2).await;
    zone_kill(&scene, "c");
    let numbers = rounds(&compactor, 600).await;
    check_groups(&scene, 3).await;
    let made = numbers.iter().map(|round| round.groups_made).sum::<u64>();
    assert!(made < 40, "{made} groups were made: it goes on forever");
    scene.check(3).await;
}

/// Writes something into the record of a shelf that nobody can read.
async fn damage_record(scene: &Scene, node: &Node) {
    let store = scene.store.connect();
    let key = format!("shelf:{}", Uuid::from_u128(node.id.get().into()));
    let found = store.record_get(&key).await.expect("works").expect("it was registered");
    store.record_put(&key, vec![255; 9], Some(found.version)).await.expect("works");
}

/// The compactor is a new one, which knows nothing from before.
#[compio_sim::test]
async fn test_zones_count_also_if_the_record_of_a_shelf_can_not_be_read() {
    let scene = Scene::in_zones(&["a", "a", "b", "b", "c", "c", "c"]).await;
    // Nothing is on the last one
    let last = &scene.nodes()[6];
    last.lose();
    for index in 0..60 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    damage_record(&scene, last).await;
    scene.nodes()[0].lose();
    let (_, compactor) = scene.compactor(CompactorOptions { min_age: 3600 * SECOND, ..options() }, 0.0);
    let numbers = rounds(&compactor, 300).await;
    assert!(numbers.iter().all(|round| round.problems > 0), "nobody is told");
    check_copies(&scene, 1).await;
}

#[compio_sim::test]
async fn test_groups_stay_if_the_record_of_a_shelf_can_not_be_read() {
    let scene = old_objects(&THREE, 60).await;
    let (_, first) = scene.compactor(options(), 0.0);
    rounds(&first, 300).await;
    let before = groups(&scene).await;
    assert!(!before.is_empty());
    damage_record(&scene, &scene.nodes()[0]).await;
    let (_, second) = scene.compactor(options(), 0.0);
    let numbers = rounds(&second, 300).await;
    assert_eq!(numbers.iter().map(|round| round.groups_made).sum::<u64>(), 0, "they are written anew");
    assert_eq!(groups(&scene).await, before);
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_shelf_gets_empty_also_if_the_record_of_another_can_not_be_read() {
    let scene = Scene::new(5).await;
    scene.put("one", Duration::ZERO).await;
    scene.nodes()[4].lose();
    damage_record(&scene, &scene.nodes()[4]).await;
    scene.nodes()[0].change_state(ShelfState::Draining).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 300).await;
    assert_eq!(scene.nodes()[0].state().await, ShelfState::Drained);
}
