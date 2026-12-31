//! Nodes compare what they have with what the catalog lists.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::spawn;
use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Checks;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::ShelfCheck;
use ouroblob_compactor::CompactorOptions;
use ouroblob_metrics::Page;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::node::Sick;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;
use crate::scene::options;

/// So that nothing else finds it.
fn comparing() -> CompactorOptions {
    let never = 1_000_000 * SECOND;
    CompactorOptions {
        compare_interval: 100 * SECOND,
        check_interval: never,
        look_again: never,
        min_age: never,
        ..options()
    }
}

async fn objects(nodes: u64, count: u32) -> Rc<Scene> {
    let scene = Scene::new(nodes).await;
    for index in 0..count {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    scene
}

async fn chunk_of(scene: &Scene, name: &str) -> (ChunkOwner, Chunk) {
    let object = scene.client.object_get(name).await.expect("it is there");
    scene.client.chunks(name, &object).await.expect("they are there").swap_remove(0)
}

/// Changes a byte in the header of a chunk, or changes it back.
async fn spoil(scene: &Scene, offset: Offset) {
    let node = scene.nodes().iter().find(|node| node.shelf_id() == offset.shelf).expect("there is one");
    node.rot_at(offset.volume, offset.position + 20).await;
}

/// Returns the sums of the last checks, once there are any.
async fn sums(scene: &Scene) -> ShelfCheck {
    let mut sums = ShelfCheck::default();
    for check in scene.client.catalog.check_list().await.expect("the store works").values() {
        assert!(check.began_ms > 0 && check.ended_ms >= check.began_ms);
        sums.compared += check.compared;
        sums.skipped += check.skipped;
        sums.damaged += check.damaged;
        sums.other += check.other;
        sums.missing += check.missing;
        sums.mended += check.mended;
    }
    sums
}

#[compio_sim::test]
async fn test_bad_copies_are_found_and_replaced() {
    let scene = objects(5, 12).await;
    let compared = scene.check(3).await.len() as u64;
    let catalog = &scene.client.catalog;
    let (_, damaged) = chunk_of(&scene, "1").await;
    spoil(&scene, damaged.offsets[0]).await;
    // As if the disks were put back to an older state
    let (owner, other) = chunk_of(&scene, "2").await;
    let mut offsets = other.offsets.clone();
    offsets[1] = Offset { ..damaged.offsets[1] };
    offsets[2].position += 8;
    assert!(
        catalog
            .chunk_replace(&owner, &other.offsets, &offsets, Stopwatch::start(), MAX_WRITE_TIME)
            .await
            .expect("works")
    );

    let (_, compactor) = scene.compactor(comparing(), 0.0);
    rounds(&compactor, 20).await;
    let expected =
        ShelfCheck { compared, damaged: 1, other: 1, missing: 1, mended: 3, ..ShelfCheck::default() };
    assert_eq!(sums(&scene).await, expected);
    scene.check(3).await;
    // The next one finds nothing
    rounds(&compactor, 120).await;
    assert_eq!(sums(&scene).await, ShelfCheck { compared, ..ShelfCheck::default() });
}

#[compio_sim::test]
async fn test_a_copy_that_the_disk_cannot_read_is_replaced() {
    let scene = objects(5, 12).await;
    for node in scene.nodes() {
        node.close().await;
    }
    let (_, chunk) = chunk_of(&scene, "1").await;
    let bad = chunk.offsets[1];
    let node = scene.nodes().iter().find(|node| node.shelf_id() == bad.shelf).expect("there is one");
    node.break_page(bad.volume, bad.position);
    let (_, compactor) = scene.compactor(comparing(), 0.0);
    rounds(&compactor, 60).await;
    let found = sums(&scene).await;
    // Others can begin in the same page
    assert!(found.damaged > 0 && found.damaged == found.mended, "{found:?}");
    assert_eq!((found.other, found.missing), (0, 0));
    // What only has data there is found when all data is read
    let (_, chunk) = chunk_of(&scene, "1").await;
    assert!(chunk.offsets.len() == 3 && !chunk.offsets.contains(&bad));
    scene.read_once("1", Duration::ZERO).await;
}

/// Returns a metric of a compactor, if it has it.
fn metric(compactor: &SimCompactor, name: &str) -> Option<f64> {
    let mut page = Page::default();
    compactor.metrics(&mut page);
    let text = page.into_text();
    let value = text.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))?;
    Some(value.parse().expect("a number"))
}

#[compio_sim::test]
async fn test_the_metrics_say_what_is_still_bad_and_how_old_the_check_is() {
    const BAD: &str = "ouroblob_check_bad_copies";
    const AGE: &str = "ouroblob_check_age_seconds";
    let scene = objects(4, 6).await;
    let (_, chunk) = chunk_of(&scene, "1").await;
    for offset in &chunk.offsets {
        spoil(&scene, *offset).await;
    }
    let (_, compactor) = scene.compactor(comparing(), 0.0);
    let compactor = Rc::new(compactor);
    let runs = compactor.clone();
    // Only one that works shows them
    let work = spawn(async move { runs.run().await });
    sleep(60 * SECOND).await;
    assert_eq!(metric(&compactor, BAD), Some(3.0), "nothing can replace them");
    let age = metric(&compactor, AGE).expect("there was one");
    assert!((30.0..70.0).contains(&age), "{age}");
    // One is good again, and replaces the others
    spoil(&scene, chunk.offsets[0]).await;
    sleep(100 * SECOND).await;
    assert_eq!(metric(&compactor, BAD), Some(0.0));
    assert!(metric(&compactor, AGE).is_some_and(|age| age < 100.0));

    // Another one may do the work now
    drop(work);
    let (_, other) = scene.compactor(comparing(), 0.0);
    assert_eq!((metric(&other, BAD), metric(&other, AGE)), (None, None));
}

#[compio_sim::test]
async fn test_nothing_changes_if_all_copies_are_bad() {
    let scene = objects(5, 6).await;
    let compared = scene.check(3).await.len() as u64;
    let (_, before) = chunk_of(&scene, "1").await;
    for offset in &before.offsets {
        spoil(&scene, *offset).await;
    }
    let (_, compactor) = scene.compactor(comparing(), 0.0);
    rounds(&compactor, 20).await;
    let expected = ShelfCheck { compared, damaged: 3, ..ShelfCheck::default() };
    assert_eq!(sums(&scene).await, expected);
    assert_eq!(chunk_of(&scene, "1").await.1, before);
    // One can be read again
    spoil(&scene, before.offsets[1]).await;
    rounds(&compactor, 120).await;
    assert_eq!(sums(&scene).await, ShelfCheck { damaged: 2, mended: 2, ..expected });
    assert!(chunk_of(&scene, "1").await.1.offsets.contains(&before.offsets[1]));
    scene.check(3).await;
}

/// Does something after the first answer of nodes, before the compactor hears it.
fn after_first_answer(scene: &Rc<Scene>, change: impl AsyncFn() + 'static) -> RemoteNodes {
    let change = Cell::new(Some(change));
    let hook = move |call: &'static str, _| {
        if call == "chunk_check"
            && let Some(change) = change.take()
        {
            spawn(async move { change().await }).detach();
            return 5 * SECOND;
        }
        Duration::ZERO
    };
    RemoteNodes { after: Hook::new(hook), ..scene.client.nodes.clone() }
}

#[compio_sim::test]
async fn test_an_old_answer_changes_nothing() {
    // One shelf at a time, so that the first answer is the one that is wrong
    for case in ["good again", "moved", "deleted"] {
        let scene = objects(4, 1).await;
        let (owner, before) = chunk_of(&scene, "0").await;
        let bad = before.offsets[0];
        for offset in &before.offsets {
            // Whichever node answers first
            spoil(&scene, *offset).await;
        }
        let (of, chunk) = (scene.clone(), before.clone());
        let change = async move || {
            for offset in &chunk.offsets {
                spoil(&of, *offset).await;
            }
            let catalog = &of.client.catalog;
            match case {
                "moved" => {
                    // Another process has replaced one by a new copy
                    let data = ouroblob_compactor::Nodes::chunk_read(&of.client.nodes, bad, chunk.crc32c);
                    let data = data.await.expect("it is good again");
                    let free = of
                        .nodes()
                        .iter()
                        .find(|node| chunk.offsets.iter().all(|offset| offset.shelf != node.shelf_id()));
                    let text = owner.as_str().to_owned();
                    let new = free.expect("there are four").write(text.into(), data, true, false).await;
                    let mut offsets = chunk.offsets.clone();
                    offsets[0] = new.expect("the disk works");
                    assert!(
                        catalog
                            .chunk_replace(
                                &owner,
                                &chunk.offsets,
                                &offsets,
                                Stopwatch::start(),
                                MAX_WRITE_TIME
                            )
                            .await
                            .expect("works")
                    );
                    spoil(&of, bad).await;
                }
                "deleted" => of.delete("0").await,
                _ => {}
            }
        };
        let (_, compactor) = scene.compactor_with(comparing(), after_first_answer(&scene, change));
        rounds(&compactor, 20).await;
        let found = sums(&scene).await;
        assert!(found.compared > 0, "{case}");
        assert_eq!((found.damaged, found.other, found.missing, found.mended), (0, 0, 0, 0), "{case}");
        match case {
            "deleted" => assert!(scene.client.object_get("0").await.is_none()),
            "moved" => assert_ne!(chunk_of(&scene, "0").await.1.offsets[0], bad),
            _ => assert_eq!(chunk_of(&scene, "0").await.1, before),
        }
        scene.check(3).await;
    }
}

#[compio_sim::test]
async fn test_a_node_that_has_just_started_has_lost_nothing() {
    let scene = objects(4, 10).await;
    let node = &scene.nodes()[0];
    node.sick.set(Sick::HasJustStarted);
    let mut before = Vec::new();
    for index in 0..10 {
        before.push(chunk_of(&scene, &format!("{index}")).await.1);
    }
    let all = scene.check(3).await;
    let (all, of_node) = (all.len(), all.iter().filter(|offset| offset.shelf == node.shelf_id()).count());
    let (_, compactor) = scene.compactor(comparing(), 0.0);
    rounds(&compactor, 20).await;
    let checks = scene.client.catalog.check_list().await.expect("works");
    assert_eq!((checks.len(), checks.get(&node.shelf_id())), (3, None), "nobody knows about it");
    assert_eq!(sums(&scene).await, ShelfCheck { compared: (all - of_node) as u64, ..ShelfCheck::default() });
    for (index, before) in before.iter().enumerate() {
        assert_eq!(chunk_of(&scene, &format!("{index}")).await.1, *before);
    }
    node.sick.set(Sick::Nothing);
    rounds(&compactor, 120).await;
    assert_eq!(sums(&scene).await, ShelfCheck { compared: all as u64, ..ShelfCheck::default() });
}

#[compio_sim::test]
async fn test_a_bad_copy_in_a_group_is_restored() {
    let scene = old_objects(40).await;
    let options = CompactorOptions { min_age: options().min_age, ..comparing() };
    let (_, compactor) = scene.compactor(options, 0.0);
    rounds(&compactor, 60).await;
    let before = groups(&scene).await;
    let mut chunk = chunk_of(&scene, "0").await.1;
    for index in 1..40 {
        if scene.is_grouped(chunk.offsets[0]).await {
            break;
        }
        chunk = chunk_of(&scene, &format!("{index}")).await.1;
    }
    let bad = chunk.offsets[0];
    assert!(scene.is_grouped(bad).await, "none is in a group");
    spoil(&scene, bad).await;
    rounds(&compactor, 400).await;
    let after = groups(&scene).await;
    let has_it = |group: &&ouroblob_catalog::GroupRecord| group.number_of(bad.shelf, bad.volume).is_some();
    assert!(before.iter().any(|group| has_it(&group)) && !after.iter().any(|group| has_it(&group)));
    scene.check(3).await;
}

/// It is stopped at any moment, its calls fail, and no record ever lists fewer copies.
#[compio_sim::test]
async fn test_a_check_goes_on_whoever_does_it() {
    let scene = objects(5, 30).await;
    for index in [3, 7, 8, 20] {
        spoil(&scene, chunk_of(&scene, &format!("{index}")).await.1.offsets[1]).await;
    }
    let first = chunk_of(&scene, "3").await.1;
    let compactors = scene.spawn_compactors(comparing(), 0.02);
    for _ in 0..600 {
        sleep(SECOND).await;
        for index in [3, 7, 8, 20] {
            assert!(chunk_of(&scene, &format!("{index}")).await.1.offsets.len() >= 3);
        }
    }
    drop(compactors);
    assert!(!chunk_of(&scene, "3").await.1.offsets.contains(&first.offsets[1]));
    let (_, compactor) = scene.compactor(comparing(), 0.0);
    rounds(&compactor, 200).await;
    assert_eq!(scene.client.catalog.check_running().await.expect("works"), None);
    let found = sums(&scene).await;
    assert_eq!((found.damaged, found.other, found.missing), (0, 0, 0));
    scene.check(3).await;
}

/// The file system of a node was repaired, and most is gone.
#[compio_sim::test]
async fn test_a_shelf_that_has_lost_much_gets_it_back() {
    let scene = objects(5, 300).await;
    let lost = scene.nodes()[2].shelf_id();
    let catalog = &scene.client.catalog;
    let mut missing = 0;
    for index in 0..300 {
        let name = format!("{index}");
        let object = scene.client.object_get(&name).await.expect("it is there");
        for (owner, chunk) in scene.client.chunks(&name, &object).await.expect("they are there") {
            let mut offsets = chunk.offsets.clone();
            for offset in offsets.iter_mut().filter(|offset| offset.shelf == lost) {
                offset.position += 1 << 30;
                missing += 1;
            }
            if offsets != chunk.offsets {
                assert!(
                    catalog
                        .chunk_replace(&owner, &chunk.offsets, &offsets, Stopwatch::start(), MAX_WRITE_TIME)
                        .await
                        .expect("works")
                );
            }
        }
    }
    let (_, compactor) = scene.compactor(comparing(), 0.0);
    let mut numbers = Vec::new();
    while catalog.check_list().await.expect("the store works").is_empty() {
        numbers.extend(rounds(&compactor, 5).await);
    }
    let found = sums(&scene).await;
    assert_eq!((found.missing, found.mended), (missing, missing));
    // It is told once that something is wrong with the whole shelf
    assert!(missing >= 100, "{missing} are too few to say so");
    assert_eq!(numbers.iter().map(|numbers| numbers.problems).sum::<u64>(), 1);
    scene.check(3).await;
}
