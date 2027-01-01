//! Values that are read, written and deleted while the compactor moves their data into groups and
//! frees the old copies. A reader finds the data wherever it is, also if it was opened long before.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::join3;
use ouroblob::Error;
use ouroblob::GetResult;
use ouroblob::Ouroblob;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::trust;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryNamespace;
use ouroblob_types::Uuid;

const SECOND: Duration = Duration::from_secs(1);
/// How old data must be before it is moved, or deleted.
const MIN_AGE: Duration = Duration::from_secs(60);
/// How long data stays at least that no key has any more, for those who still read it.
const DELETE_DELAY: Duration = Duration::from_secs(20);
const HOME: Uuid = Uuid::from_u128(77);
/// How many keys each of the clients has for itself.
const KEYS: u64 = 10;

type Working = Compactor<MemoryCatalog, MemoryMeta, GrpcNodes<MemoryMeta>>;

/// What a client has written.
struct User {
    ouroblob: Ouroblob,
    index: u64,
    /// Which value each key has.
    values: RefCell<BTreeMap<String, u64>>,
    /// Since when a value may be replaced or deleted.
    replaced: RefCell<HashMap<u64, Instant>>,
    last: Cell<u64>,
}

/// Some of the second client have two chunks.
fn content(value: u64) -> Content {
    let size =
        if value / 100_000 == 2 && value.is_multiple_of(8) { 9 << 20 } else { (value * 7919) % (200 << 10) };
    Content { seed: value, size }
}

impl User {
    fn key(&self) -> String {
        format!("{}/{}", self.index, below(KEYS))
    }

    async fn put(&self, key: &str) {
        self.last.set(self.last.get() + 1);
        let value = self.index * 100_000 + self.last.get();
        self.replace(key);
        let content = content(value);
        let put = self.ouroblob.put(key, content.bytes(0..content.size));
        put.attribute("value", value.to_string()).await.expect("nothing fails for long");
        self.values.borrow_mut().insert(key.to_owned(), value);
    }

    fn replace(&self, key: &str) {
        if let Some(value) = self.values.borrow_mut().remove(key) {
            self.replaced.borrow_mut().insert(value, Instant::now());
        }
    }

    /// Reads a value. It can only be gone if its key has another one, or none, for long enough. While the
    /// node is away that had its data, nobody can tell that from data that will be there again.
    async fn check(&self, found: GetResult) {
        let value: u64 = found.record.attributes["value"].parse().expect("it is a number");
        let content = content(value);
        match found.value.bytes().await {
            Ok(bytes) => assert!(bytes == content.bytes(0..content.size), "{value} is something else"),
            Err(error @ (Error::Gone | Error::Unavailable(_))) => {
                let since = self.replaced.borrow().get(&value).map(Instant::elapsed);
                assert!(
                    since.is_some_and(|since| since >= DELETE_DELAY),
                    "{value}, replaced {since:?} ago, can't be read: {error}"
                );
            }
            Err(error) => panic!("{value} can't be read: {error}"),
        }
    }

    async fn change(&self) {
        let key = self.key();
        match below(4) {
            0 => {
                self.replace(&key);
                match self.ouroblob.delete(&key).await {
                    Ok(()) | Err(Error::NotFound) => {}
                    Err(error) => panic!("{key} can't be deleted: {error}"),
                }
            }
            1 => match self.ouroblob.update(&key).attribute("more", "said").await {
                Ok(_) => assert!(self.values.borrow().contains_key(&key)),
                Err(Error::NotFound) => assert!(!self.values.borrow().contains_key(&key)),
                Err(error) => panic!("{key} can't be updated: {error}"),
            },
            _ => self.put(&key).await,
        }
    }
}

/// Starts nodes and clients with old values, and returns a compactor that looks again at what is used
/// after this time.
async fn old_values(look_again: Duration) -> (ObjectScene, Vec<User>, Working) {
    let scene = ObjectScene::start(8, 3).await;
    let namespace = MemoryNamespace::new(KeyOrder::Hierarchical);
    scene.store.add_namespace(HOME, namespace.clone());
    let user = |index| {
        let keys = namespace.connect(&format!("user {index}"));
        let ouroblob = Ouroblob::new(scene.client.clone(), scene.store.connect(), keys, HOME);
        // The first one's values have records of their own from the start, and those of the second one if
        // they have two chunks
        ouroblob.set_max_listed([0, 1, 16][index as usize - 1]);
        let (values, replaced, last) = Default::default();
        User { ouroblob, index, values, replaced, last }
    };
    let users: Vec<_> = (1..4).map(user).collect();
    for user in &users {
        for index in 0..KEYS {
            user.put(&format!("{}/{index}", user.index)).await;
        }
    }
    // The nodes close their volumes after an hour
    sleep(3800 * SECOND).await;
    let options = CompactorOptions {
        min_age: MIN_AGE,
        max_write_time: 30 * SECOND,
        delete_delay: DELETE_DELAY,
        look_again,
        group_volume: 400 << 10,
        // The nodes are in two zones
        zone_safe_groups: false,
        ..CompactorOptions::default()
    };
    let meta = scene.store.connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let compactor = Compactor::new(catalog, meta.clone(), GrpcNodes::new(meta).with_trust(trust()), options);
    (scene, users, compactor.expect("the times are right"))
}

/// Values that are replaced or deleted while somebody has them open, after their data was moved.
async fn values_stay_for_readers() {
    let (_scene, users, compactor) = old_values(SECOND).await;
    let (mut made, mut freed) = (0, 0);
    for _ in 0..20 {
        let numbers = compactor.round().await.expect("nothing fails");
        made += numbers.groups_made;
        freed += numbers.volumes_freed;
        sleep(10 * SECOND).await;
    }
    assert!(made > 0 && freed > 0, "{made} groups made, {freed} volumes freed");

    let mut opened = Vec::new();
    for user in &users {
        for index in 0..KEYS {
            let found = user.ouroblob.get(format!("{}/{index}", user.index)).await.expect("the store works");
            opened.push((user, found.expect("it is there")));
        }
    }
    let started = Instant::now();
    for user in &users {
        for index in 0..KEYS {
            let key = format!("{}/{index}", user.index);
            if index % 2 == 0 {
                user.put(&key).await;
            } else {
                user.replace(&key);
                user.ouroblob.delete(&key).await.expect("it is there");
            }
        }
    }
    // The rest of the time is for the reads
    while started.elapsed() < DELETE_DELAY / 2 {
        compactor.round().await.expect("nothing fails");
        sleep(2 * SECOND).await;
    }
    join_all(opened.into_iter().map(|(user, found)| user.check(found))).await;
    assert!(started.elapsed() < DELETE_DELAY, "they were read too late to tell anything");

    // Later it goes, so it was only kept for them
    let mut freed = 0;
    for _ in 0..10 {
        sleep(10 * SECOND).await;
        freed += compactor.round().await.expect("nothing fails").volumes_freed;
    }
    assert!(freed > 0, "nothing is freed");
}

#[test]
fn test_values_stay_for_those_who_read_them_when_they_are_replaced() {
    long("values_stay_for_readers", values_stay_for_readers);
}

async fn moves(fails_nodes: bool) {
    let (scene, users, compactor) = old_values(30 * SECOND).await;
    let (is_over, made, freed) = (Cell::new(false), Cell::new(0), Cell::new(0));
    let compact = async {
        for _ in 0..60 {
            // While a node is away, a round can fail
            match compactor.round().await {
                Ok(numbers) => {
                    made.set(made.get() + numbers.groups_made);
                    freed.set(freed.get() + numbers.volumes_freed);
                }
                Err(error) => assert!(fails_nodes, "{error}"),
            }
            sleep(10 * SECOND).await;
        }
        is_over.set(true);
    };
    let nodes = async {
        while fails_nodes && !is_over.get() {
            sleep(SECOND * below(120) as u32).await;
            let node = &scene.nodes[below(8) as usize];
            node.kill();
            sleep(SECOND * below(10) as u32).await;
            node.restart();
            scene.until_ready().await;
        }
    };
    let clients = join_all(users.iter().map(async |user| {
        let change = async {
            while !is_over.get() {
                sleep(SECOND * below(60) as u32).await;
                user.change().await;
            }
        };
        let read = async {
            while !is_over.get() {
                let found = user.ouroblob.get(user.key()).await.expect("the store works");
                // Often only long after it was found
                sleep(SECOND * if chance(0.5) { 0 } else { below(300) as u32 }).await;
                if let Some(found) = found {
                    user.check(found).await;
                }
                sleep(SECOND * below(5) as u32).await;
            }
        };
        join(change, read).await;
    }));
    join3(compact, nodes, clients).await;
    assert!(made.get() > 0 && freed.get() > 0, "{} groups made, {} volumes freed", made.get(), freed.get());
    for user in &users {
        for index in 0..KEYS {
            let key = format!("{}/{index}", user.index);
            let found = user.ouroblob.get(&key).fresh().await.expect("the store works");
            let expected = user.values.borrow().get(&key).copied();
            let value =
                found.as_ref().map(|found| found.record.attributes["value"].parse().expect("a number"));
            assert_eq!(value, expected, "{key}");
            if let Some(found) = found {
                user.check(found).await;
            }
        }
    }
}

/// Runs a test that takes longer than an hour of the simulated clock.
fn long<F: Future<Output = ()> + 'static>(name: &str, test: fn() -> F) {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run(name, test);
}

#[test]
fn test_values_are_read_while_their_data_moves() {
    long("values_move", || moves(false));
}

#[test]
fn test_values_are_read_while_their_data_moves_and_nodes_fail() {
    long("values_move_nodes", || moves(true));
}
