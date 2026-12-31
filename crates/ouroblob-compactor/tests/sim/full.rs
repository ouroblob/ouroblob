//! Disks that are full get space back.

use std::collections::HashSet;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::VolumeKey;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;

use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;
use crate::scene::options;

/// Makes nodes with small disks that tell how much room they have, and a compactor.
async fn small_disks(nodes: u64, reserve: u64, parity: u32) -> (Rc<Scene>, SimCompactor, JoinHandle<()>) {
    let scene = Scene::new(nodes).await;
    scene.store.connect().config_set(GROUP_PARITY, parity).await.expect("the store works");
    for node in scene.nodes() {
        node.capacity.set(Some(1 << 20));
        node.reserve.set(reserve);
    }
    let reported = scene.clone();
    let reports = spawn(async move {
        loop {
            for node in reported.nodes() {
                node.report().await;
            }
            sleep(SECOND).await;
        }
    });
    let (_, compactor) = scene.compactor(CompactorOptions { max_used: 0.8, ..options() }, 0.0);
    (scene, compactor, reports)
}

async fn is_full(scene: &Scene, name: &str) -> bool {
    scene.client.object_put(name, Duration::ZERO).await.is_err()
}

/// Writes objects until there is no room for more, and returns their names.
async fn fill(scene: &Scene, turn: u32) -> Vec<String> {
    let mut names = Vec::new();
    loop {
        let name = format!("{turn}-{}", names.len());
        if is_full(scene, &name).await {
            assert!(names.len() > 5, "turn {turn}: only {} fit", names.len());
            return names;
        }
        // Written again, as the scene only knows of its own
        scene.put(&name, Duration::ZERO).await;
        names.push(name);
    }
}

/// Deletes all objects that aren't needed for something to stay in each volume. So none can
/// just be deleted, and what is left must go somewhere else first.
async fn delete_most(scene: &Scene, names: &[String]) {
    let mut kept = HashSet::new();
    for name in names {
        let chunks = scene.chunks(name).await;
        let volumes = chunks.iter().flat_map(|(_, chunk)| &chunk.offsets).map(|at| VolumeKey::from(*at));
        let new: Vec<_> = volumes.filter(|volume| !kept.contains(volume)).collect();
        if new.is_empty() {
            scene.delete(name).await;
        }
        kept.extend(new);
    }
}

/// Works until users can write again.
async fn until_room(scene: &Scene, compactor: &SimCompactor) {
    let mut waited = 0;
    while is_full(scene, "probe").await {
        assert!(waited < 100, "it stays full");
        rounds(compactor, 10).await;
        waited += 1;
    }
}

async fn gets_space_back(parity: u32) {
    let (scene, compactor, reports) = small_disks(7, 350 << 10, parity).await;
    for turn in 0..2 {
        let names = fill(&scene, turn).await;
        delete_most(&scene, &names).await;
        until_room(&scene, &compactor).await;
        rounds(&compactor, 200).await;
        scene.check(3).await;
    }
    drop(reports);
}

#[compio_sim::test]
async fn test_a_full_cluster_gets_space_back_with_copies() {
    gets_space_back(0).await;
}

#[compio_sim::test]
async fn test_a_full_cluster_gets_space_back_with_groups() {
    gets_space_back(2).await;
}

/// The copies that are missing then must not take what it needs to free space.
#[compio_sim::test]
async fn test_a_full_cluster_that_loses_a_disk_gets_space_back() {
    let (scene, compactor, reports) = small_disks(4, 150 << 10, 0).await;
    let names = fill(&scene, 0).await;
    compactor.round().await.expect("works");
    scene.nodes()[0].lose();
    rounds(&compactor, 300).await;
    delete_most(&scene, &names).await;
    until_room(&scene, &compactor).await;
    rounds(&compactor, 600).await;
    scene.check(3).await;
    drop(reports);
}
