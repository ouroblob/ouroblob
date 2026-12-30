//! A store that fails for a moment, or has a record that nobody can read, doesn't keep the
//! data from being repaired.

use std::time::Duration;
use std::time::Instant;

use compio::runtime::spawn;
use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::Read;
use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::Records;

use crate::client::BUCKET;
use crate::group::groups;
use crate::group::rounds;
use crate::losses::grouped_in;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::long;
use crate::scene::options;

#[compio_sim::test]
async fn test_a_record_that_can_not_be_read_does_not_stop_repair() {
    let (scene, compactor) = grouped_in(Scene::new(9).await, 40).await;
    for index in 100..120 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let bucket = scene.client.catalog.bucket_get(BUCKET, Read::Fresh).await.expect("works");
    let key = ChunkOwner::object(bucket.expect("it is there").id, "!").expect("a good name").to_string();
    scene.store.connect().record_put(&key, vec![255; 9], None).await.expect("works");
    for node in &scene.nodes()[..3] {
        node.lose();
        let numbers = rounds(&compactor, 400).await;
        assert!(numbers.iter().any(|numbers| numbers.problems > 0), "nobody is told");
    }
    for index in (0..40).chain(100..120) {
        scene.read_once(&format!("{index}"), Duration::ZERO).await;
    }
}

async fn fails_at_times() {
    let (scene, _) = grouped_in(Scene::new(9).await, 40).await;
    for index in 100..160 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    // To look at all copies takes some minutes
    let options = CompactorOptions {
        max_rate: 4 << 10,
        repair_rate: 4 << 10,
        max_write_time: 3000 * SECOND,
        min_age: 6000 * SECOND,
        ..options()
    };
    let (session, compactor) = scene.compactor(options, 0.0);
    compactor.round().await.expect("works");
    let trouble = spawn(async move {
        loop {
            sleep(20 * SECOND).await;
            session.set_away(true);
            sleep(SECOND / 5).await;
            session.set_away(false);
        }
    });
    let lost = &scene.nodes()[0];
    lost.lose();
    let start = Instant::now();
    while start.elapsed() < 6000 * SECOND {
        // If it fails, the next one may work
        _ = compactor.round().await;
        sleep(5 * SECOND).await;
    }
    drop(trouble);
    // The groups that have lost a volume may still be there, until they are old, but nothing
    // is in them
    let mut damaged = groups(&scene).await;
    damaged.retain(|group| group.volumes().any(|volume| volume.shelf == lost.shelf_id()));
    for offset in scene.check(3).await {
        let number = |group: &GroupRecord| group.number_of(offset.shelf, offset.volume);
        assert!(damaged.iter().all(|group| number(group).is_none()), "{offset} was not saved");
    }
}

#[test]
fn test_a_store_that_fails_at_times_does_not_stop_repair() {
    long("fails_at_times", fails_at_times);
}
