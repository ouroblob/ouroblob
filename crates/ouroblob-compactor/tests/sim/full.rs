//! Disks that are full get space back.

use std::collections::HashSet;
use std::time::Duration;

use compio::runtime::spawn;
use compio::time::sleep;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::VolumeKey;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;

use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

/// Every volume still has something that is used, so all of that must go somewhere else first.
async fn gets_space_back(parity: u32) {
    let scene = Scene::new(7).await;
    scene.store.connect().config_set(GROUP_PARITY, parity).await.expect("the store works");
    for node in scene.nodes() {
        node.capacity.set(Some(1 << 20));
    }
    let reports = {
        let scene = scene.clone();
        spawn(async move {
            loop {
                for node in scene.nodes() {
                    node.report().await;
                }
                sleep(SECOND).await;
            }
        })
    };
    let options = CompactorOptions { max_used: 0.8, ..options() };
    let (_, compactor) = scene.compactor(options, 0.0);
    let is_full = async |name: &str| scene.client.object_put(name, Duration::ZERO).await.is_err();
    for turn in 0..2 {
        let mut names = Vec::new();
        for index in 0.. {
            let name = format!("{turn}-{index}");
            if is_full(&name).await {
                break;
            }
            // Written again, as the scene only knows of its own
            scene.put(&name, Duration::ZERO).await;
            names.push(name);
        }
        assert!(names.len() > 5, "turn {turn}: only {} fit", names.len());
        // Something stays in each volume, so none can just be deleted
        let mut kept = HashSet::new();
        for name in &names {
            let chunks = scene.chunks(name).await;
            let volumes = chunks.iter().flat_map(|(_, chunk)| &chunk.offsets).map(|at| VolumeKey::from(*at));
            let new: Vec<_> = volumes.filter(|volume| !kept.contains(volume)).collect();
            if new.is_empty() {
                scene.delete(name).await;
            }
            kept.extend(new);
        }
        // Users can write again after a while, and what is left is still there
        let mut waited = 0;
        while is_full("probe").await {
            assert!(waited < 100, "turn {turn}: it stays full");
            rounds(&compactor, 10).await;
            waited += 1;
        }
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
