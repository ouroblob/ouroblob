//! One shard of the store comes back empty, with the record of the bucket.

use std::collections::BTreeSet;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::rand::below;
use futures_util::future::join;
use ouroblob_catalog::Guards;
use ouroblob_compactor::VolumeKey;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfState;

use crate::client::BUCKET;
use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

#[compio_sim::test]
async fn test_nothing_is_deleted_after_a_shard_came_back_empty() {
    let scene = Scene::new(4).await;
    for index in 0..16 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    // So that some volumes were seen to be unused already
    scene.delete("0").await;
    sleep(61 * SECOND).await;
    compactor.round().await.expect("works");
    scene.store.lose_shard(&format!("bucket:{BUCKET}"), 4);

    let store = scene.store.connect();
    let objects = async || store.record_scan("object:", "object;", 100).await.expect("works").len();
    let volumes = async || {
        let mut volumes = BTreeSet::<VolumeKey>::new();
        for node in scene.nodes() {
            let all = node.volumes().await.expect("it runs").into_iter();
            // Nobody deletes the others
            volumes.extend(all.filter(|volume| volume.closed_ms.is_some()).map(|volume| volume.key));
        }
        volumes
    };
    let (left, before) = (objects().await, volumes().await);
    assert!(left > 0 && before.len() > 5);
    let numbers = rounds(&compactor, 300).await;
    assert!(numbers.iter().all(|numbers| numbers.problems > 0 && numbers.volumes_freed == 0), "{numbers:?}");
    assert_eq!(objects().await, left);
    assert!(before.is_subset(&volumes().await));

    scene.client.catalog.guards_renew().await.expect("works");
    rounds(&compactor, 300).await;
    assert_eq!(objects().await, 0, "their bucket is gone");
    assert!(before.is_disjoint(&volumes().await));
}

#[compio_sim::test]
async fn test_a_shelf_is_not_drained_by_a_look_during_which_a_shard_was_away() {
    // So that nothing can leave the shelf
    let scene = Scene::new(3).await;
    scene.put("a", Duration::ZERO).await;
    let node = &scene.nodes()[0];
    for node in scene.nodes() {
        node.close().await;
    }
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    node.change_state(ShelfState::Draining).await;
    sleep(120 * SECOND).await;
    let objects = scene.store.connect().record_scan("object:", "object;", 1).await.expect("works");
    for round in 0..60 {
        let whole = scene.store.snapshot();
        let back = async {
            scene.store.lose_shard(&objects[0].key, 64);
            sleep(Duration::from_millis(below(500))).await;
            scene.store.put_back(&whole);
        };
        join(back, async { compactor.round().await.expect("works") }).await;
        assert_eq!(node.state().await, ShelfState::Draining, "{round}");
        sleep(3 * SECOND).await;
    }
    scene.check(3).await;
}
