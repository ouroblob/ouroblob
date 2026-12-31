//! A clock that is wrong makes nothing look old.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::machine;
use compio_sim::machine::Machine;
use compio_sim::process;
use compio_sim::rand::below;
use compio_sim::time::set_clock_skew;
use ouroblob_catalog::BucketChange;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ExpiryRule;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::NewUpload;
use ouroblob_meta::Cluster;
use ouroblob_meta::MemoryStore;

use crate::client::BUCKET;
use crate::node::Sick;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const MONTH_MS: i64 = 31 * 24 * 60 * 60 * 1000;

/// Puts the clock of a machine a month ahead, or right again.
fn put_ahead(machine: Machine, is_ahead: bool) {
    set_clock_skew(machine, if is_ahead { MONTH_MS * 1_000_000 } else { 0 });
}

/// Whether the compactor says that the clocks are apart.
async fn are_apart(store: &MemoryStore) -> bool {
    let stats = store.connect().compactor_stats().await.expect("the store works");
    stats.expect("it has looked at everything").clocks_apart
}

/// Returns how many objects and uploads there are.
async fn count(catalog: &MemoryCatalog) -> (usize, usize) {
    let objects = catalog.object_list(BUCKET, "", "", "", 1000).await.expect("works").objects;
    (objects.len(), catalog.upload_list(BUCKET, "", None, 1000).await.expect("works").len())
}

/// Starts some objects and uploads that last a day, and a compactor on a machine of its own. It
/// does nothing while it is paused.
async fn start() -> (Rc<Scene>, Machine, Rc<Cell<bool>>) {
    let scene = Scene::new(3).await;
    let catalog = &scene.client.catalog;
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
        catalog.upload_create(BUCKET, &format!("{index}"), NewUpload::default()).await.expect("works");
    }
    let days = Some(1);
    let rule = ExpiryRule { is_enabled: true, object_days: days, upload_days: days, ..ExpiryRule::default() };
    catalog.bucket_configure(BUCKET, BucketChange::Expiry(vec![rule])).await.expect("configures it");
    let machine = machine::add("compactor", machine::add_datacenter());
    let paused = Rc::new(Cell::new(false));
    let shared = (scene.clone(), paused.clone());
    let main = move || {
        let (scene, paused) = shared.clone();
        async move {
            let (_, compactor) = scene.compactor(options(), 0.0);
            loop {
                while paused.get() {
                    sleep(100 * SECOND).await;
                }
                compactor.round().await.expect("the store works");
                sleep(5 * SECOND).await;
            }
        }
    };
    process::Builder::new("compactor").machine(machine).spawn(main);
    (scene, machine, paused)
}

#[test]
fn test_nothing_is_deleted_while_a_clock_is_wrong() {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run("wrong_clocks", wrong_clocks);
}

async fn wrong_clocks() {
    let (scene, machine, paused) = start().await;
    let (store, catalog) = (&scene.store, &scene.client.catalog);
    put_ahead(machine, true);
    sleep(200 * SECOND).await;
    assert!(count(catalog).await == (20, 20) && are_apart(store).await, "that of the compactor");
    put_ahead(machine, false);
    sleep(200 * SECOND).await;
    assert!(count(catalog).await == (20, 20) && !are_apart(store).await, "all of them are right");

    // They are old enough by now
    store.set_clock_off(MONTH_MS);
    paused.set(true);
    sleep(3 * DAY).await;
    paused.set(false);
    sleep(300 * SECOND).await;
    assert!(count(catalog).await == (20, 20) && are_apart(store).await, "that of the store");
    store.set_clock_off(0);
    let node = &scene.nodes()[1];
    node.clock_off_ms.set(-MONTH_MS);
    sleep(200 * SECOND).await;
    assert!(count(catalog).await == (20, 20) && are_apart(store).await, "that of a node");
    node.clock_off_ms.set(0);
    node.sick.set(Sick::Hangs);
    sleep(400 * SECOND).await;
    assert_eq!(count(catalog).await, (20, 20), "nobody knows that of a node that hangs");
    node.sick.set(Sick::Nothing);
    sleep(400 * SECOND).await;
    assert_eq!(count(catalog).await, (0, 0));
    assert!(!are_apart(store).await);
}

#[test]
fn test_a_clock_that_jumps_deletes_nothing() {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run("jumping_clock", jumping_clock);
}

async fn jumping_clock() {
    let (scene, machine, _) = start().await;
    // At any moment of what the compactor does while it asks. After that it only counts the time
    // that passes, which no test here shows: no time passes in a walk without repairs
    for index in 0..4000 {
        put_ahead(machine, index % 2 == 0);
        let longest = if index % 200 < 10 { 3_000_000 } else { 300 };
        sleep(Duration::from_micros(below(longest))).await;
    }
    put_ahead(machine, false);
    assert_eq!(count(&scene.client.catalog).await, (20, 20));
}
