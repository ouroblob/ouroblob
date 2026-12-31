//! Clients that put, get and delete the same few keys while the store of the keys loses answers,
//! and nodes fail. All that they were told must be true: above all, only `Unknown` may leave open
//! whether something has changed.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::StreamExt;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::join4;
use futures_util::future::select;
use ouroblob::Error;
use ouroblob::Event;
use ouroblob::GetResult;
use ouroblob::Ouroblob;
use ouroblob::Version;
use ouroblob::objects::Client;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::StorageNode;
use ouroblob_integration::trust;
use ouroblob_meta::KeyFault;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::MemoryNamespace;
use ouroblob_test_history::Heard;
use ouroblob_test_history::KeyAnswer;
use ouroblob_test_history::KeyCondition;
use ouroblob_test_history::KeyEvent;
use ouroblob_test_history::KeyRequest;
use ouroblob_test_history::Last;
use ouroblob_test_history::Watched;
use ouroblob_test_history::Written;
use ouroblob_test_history::check_keys;
use ouroblob_test_history::check_watch;
use ouroblob_types::Uuid;

const KEYS: [&str; 3] = ["a", "a/b", "b"];
const PROCESSES: usize = 3;
const CLIENTS: usize = 6;
const CALLS: usize = 25;
/// The latest that a write can come after its answer.
const LATE: u64 = 4000;

/// Gives a value a number, which says what it has.
fn content(value: u64) -> Content {
    Content { seed: value, size: (value * 7919) % 5000 }
}

fn written(version: &Version) -> Written {
    Written { id: version.id, modifications: version.modifications }
}

/// Reads a value, and returns what its client was told.
async fn read(found: GetResult) -> KeyAnswer {
    let value: u64 = found.record.attributes["value"].parse().expect("it is a number");
    let expected = content(value);
    match found.value.bytes().await {
        Ok(bytes) if found.record.size == expected.size && bytes == expected.bytes(0..expected.size) => {
            KeyAnswer::Found(Some((value, written(&found.record.version))))
        }
        Ok(bytes) => KeyAnswer::Damaged(format!("{} bytes that aren't those of {value}", bytes.len())),
        Err(_) => KeyAnswer::Unknown,
    }
}

fn failed(error: Error) -> KeyAnswer {
    match error {
        Error::Conflict { found } => KeyAnswer::Conflict(found.map(|found| found.id)),
        Error::NotFound => KeyAnswer::NotFound,
        Error::Unavailable(_) => KeyAnswer::NothingDone,
        Error::Unknown(_) | Error::Gone => KeyAnswer::Unknown,
        error => panic!("nobody has asked for this: {error}"),
    }
}

/// Whether a key is in a range. An empty end is none.
fn is_in(order: KeyOrder, key: &str, start: &str, end: &str) -> bool {
    order.compare(key, start).is_ge() && (end.is_empty() || order.compare(key, end).is_lt())
}

struct Clients {
    order: KeyOrder,
    processes: Vec<Ouroblob>,
    start: Instant,
    now: Cell<Duration>,
    values: Cell<u64>,
    events: RefCell<Vec<KeyEvent>>,
}

impl Clients {
    /// Returns the time since the start, but never the same twice.
    fn now(&self) -> Duration {
        self.now.set(self.start.elapsed().max(self.now.get() + Duration::from_nanos(1)));
        self.now.get()
    }

    fn note(&self, client: usize, key: &str, start: Duration, request: KeyRequest, answer: KeyAnswer) {
        let end = self.now();
        self.events.borrow_mut().push(KeyEvent { key: key.to_owned(), client, start, end, request, answer });
    }

    /// Returns the id of a version that somebody has heard of, mostly the last one.
    fn known(&self, key: &str) -> Option<i64> {
        let events = self.events.borrow();
        let mut ids =
            events.iter().rev().filter(|event| event.key == key).filter_map(|event| match event.answer {
                KeyAnswer::Put(written) | KeyAnswer::Found(Some((_, written))) => Some(written.id),
                _ => None,
            });
        ids.nth(if chance(0.2) { below(5) as usize } else { 0 })
    }

    async fn put(&self, client: usize, key: &str) {
        self.values.update(|values| values + 1);
        let value = self.values.get();
        let content = content(value);
        let put = self.processes[client].put(key, content.bytes(0..content.size));
        let put = put.attribute("value", value.to_string());
        let start;
        let (condition, done) = match (below(4), self.known(key)) {
            (0, _) => {
                start = self.now();
                (KeyCondition::Absent, put.if_absent().await)
            }
            (1 | 2, Some(id)) => {
                start = self.now();
                (KeyCondition::Version(id), put.if_version(id).await)
            }
            _ => {
                start = self.now();
                (KeyCondition::None, put.await)
            }
        };
        let answer = done.map_or_else(failed, |done| KeyAnswer::Put(written(&done.version)));
        self.note(client, key, start, KeyRequest::Put(value, condition), answer);
    }

    async fn delete(&self, client: usize, key: &str) {
        let (delete, id) = (self.processes[client].delete(key), self.known(key).filter(|_| chance(0.6)));
        let start = self.now();
        let deleted = if let Some(id) = id { delete.if_version(id).await } else { delete.await };
        let answer = deleted.map_or_else(failed, |()| KeyAnswer::Deleted);
        self.note(client, key, start, KeyRequest::Delete(id), answer);
        if id.is_none() {
            self.note_second(client, key, start);
        }
    }

    /// Returns whether it was answered.
    async fn get(&self, client: usize, key: &str) -> bool {
        let start = self.now();
        let get = self.processes[client].get(key);
        let (request, get) =
            if chance(0.5) { (KeyRequest::Get, get) } else { (KeyRequest::GetFresh, get.fresh()) };
        let answer = match get.await {
            Ok(Some(found)) => read(found).await,
            Ok(None) => KeyAnswer::Found(None),
            Err(error) => failed(error),
        };
        let is_answered = !matches!(answer, KeyAnswer::NothingDone | KeyAnswer::Unknown);
        self.note(client, key, start, request, answer);
        is_answered
    }

    async fn scan(&self, client: usize) {
        let start = self.now();
        let mut scan = self.processes[client].scan("", "");
        let mut answers = KEYS.map(|key| (key, KeyAnswer::Found(None)));
        while let Some(found) = scan.next().await {
            // It says nothing about what is missing then
            let Ok(found) = found else { return };
            let key = found.record.key.clone();
            let place =
                answers.iter_mut().find(|(other, _)| *other == key).expect("nobody has written others");
            place.1 = read(found).await;
        }
        for (key, answer) in answers {
            self.note(client, key, start, KeyRequest::GetFresh, answer);
        }
    }

    async fn delete_range(&self, client: usize) {
        let start = self.now();
        let (from, to) = ("a", if chance(0.5) { "a/b0" } else { "a0" });
        let deleted = self.processes[client].delete_range(from, to).await;
        for key in KEYS.iter().filter(|key| is_in(self.order, key, from, to)) {
            let answer = if deleted.is_ok() { KeyAnswer::Deleted } else { KeyAnswer::Unknown };
            self.note(client, key, start, KeyRequest::DeleteRange, answer);
            self.note_second(client, key, start);
        }
    }

    /// Tells what somebody hears who watches, from now on. It never ends.
    async fn watch(&self, client: usize, watched: &RefCell<Vec<Watched>>) {
        let (key, is_prefix) = [("a", true), ("", true), ("a/b", false)][below(3) as usize];
        let with_current = chance(0.5);
        let mut events = loop {
            let mut watch = self.processes[client].watch(key);
            if is_prefix {
                watch = watch.prefix();
            }
            if with_current {
                watch = watch.with_current();
            }
            if let Ok(events) = watch.await {
                break events;
            }
            sleep(Duration::from_millis(100)).await;
        };
        let (key, since, heard) = (key.to_owned(), self.now(), Vec::new());
        let index = watched.borrow().len();
        watched.borrow_mut().push(Watched { key, is_prefix, with_current, since, heard });
        while let Some(event) = events.next().await {
            let heard = match event {
                Event::Put { key, version, .. } => Heard::Put(key, version.id),
                Event::Delete { key } => Heard::Delete(key),
                Event::DeleteRange { start, end } => Heard::DeleteRange(start, end),
                Event::Current => Heard::Current,
                Event::Missed => Heard::Missed,
                event => panic!("nobody knows what this is: {event:?}"),
            };
            watched.borrow_mut()[index].heard.push((self.now(), heard));
        }
        panic!("it ends only with its client");
    }

    /// Returns how each key is, by the last reads.
    fn last(&self) -> HashMap<String, Last> {
        let events = self.events.borrow();
        let last = KEYS.map(|key| {
            let of_key = || events.iter().rev().filter(|event| event.key == key);
            let read = of_key().find_map(|event| match event.answer {
                KeyAnswer::Found(found) => Some(found.map(|(_, written)| written.id)),
                _ => None,
            });
            let version = read.expect("it was read");
            // Only what has surely made it as it is
            let changed = of_key().find(|event| match event.answer {
                KeyAnswer::Put(written) => Some(written.id) == version,
                _ => false,
            });
            (key.to_owned(), Last { version, changed: changed.map_or(Duration::ZERO, |event| event.start) })
        });
        last.into()
    }

    /// The client of Oxia sends a delete again if its answer is lost, so without a condition it can
    /// also delete what was written in between.
    fn note_second(&self, client: usize, key: &str, start: Duration) {
        if self.start.elapsed().saturating_sub(start) >= Duration::from_millis(100) {
            self.note(client, key, start, KeyRequest::DeleteRange, KeyAnswer::Unknown);
        }
    }
}

fn random_fault() -> KeyFault {
    // Below 100 ms, the client of Oxia can't have sent it again
    let answer = Duration::from_millis(if chance(0.5) { below(60) } else { 100 + below(1500) });
    match below(5) {
        4 => KeyFault::Slow(Duration::from_millis(below(60))),
        0 => KeyFault::Repeated(Duration::from_millis(100 + below(1500))),
        1 => KeyFault::Lost(answer),
        2 => KeyFault::Dropped(answer),
        _ => KeyFault::Late { answer, done: answer + Duration::from_millis(below(LATE)) },
    }
}

async fn disturb_nodes(nodes: &[StorageNode], is_over: &Cell<bool>) {
    while !is_over.get() {
        sleep(Duration::from_millis(below(4000))).await;
        let node = &nodes[below(nodes.len() as u64) as usize];
        node.kill();
        sleep(Duration::from_millis(below(3000))).await;
        node.restart();
        while !node.is_ready() {
            sleep(Duration::from_millis(100)).await;
        }
    }
}

/// What may go wrong.
#[derive(Clone, Copy, Default)]
struct Faults {
    answers: bool,
    nodes: bool,
    repeats_new: bool,
    /// Shards tell their changes late, or not at all.
    changes: bool,
}

async fn run(faults: Faults) {
    let scene = ObjectScene::start(4, 3).await;
    let order = if chance(0.5) { KeyOrder::Natural } else { KeyOrder::Hierarchical };
    let namespace = MemoryNamespace::new(order);
    namespace.set_repeating_new(faults.repeats_new);
    let open = |process: usize| {
        let meta = scene.store.connect();
        let client = Client::new(MemoryCatalog::new(meta.clone()), meta.clone(), "a").with_trust(trust());
        Ouroblob::new(client, meta, namespace.connect(&format!("process {process}")), Uuid::from_u128(1))
    };
    let clients = Clients {
        order,
        processes: (0..PROCESSES).map(open).collect(),
        start: Instant::now(),
        now: Cell::default(),
        values: Cell::default(),
        events: RefCell::default(),
    };
    let is_over = Cell::new(false);
    let disturb_keys = async {
        while faults.answers && !is_over.get() {
            sleep(Duration::from_millis(below(300))).await;
            if chance(0.05) {
                namespace.set_away(true);
                sleep(Duration::from_millis(below(1000))).await;
                namespace.set_away(false);
            } else {
                namespace.fail_write(below(3) as usize, random_fault());
            }
        }
    };
    let call = async |index: usize| {
        for _ in 0..CALLS {
            sleep(Duration::from_millis(below(if chance(0.5) { 20 } else { 500 }))).await;
            let (client, key) = (index % PROCESSES, KEYS[below(3) as usize]);
            match below(20) {
                0..10 => clients.put(client, key).await,
                10..13 => clients.delete(client, key).await,
                13 => clients.delete_range(client).await,
                14 => clients.scan(client).await,
                _ => _ = clients.get(client, key).await,
            }
        }
    };
    let all = async {
        join_all((0..CLIENTS).map(call)).await;
        is_over.set(true);
    };
    let nodes = async {
        if faults.nodes {
            disturb_nodes(&scene.nodes, &is_over).await;
        }
    };
    let changes = async {
        while faults.changes && !is_over.get() {
            sleep(Duration::from_millis(below(500))).await;
            namespace.set_slow_shard(chance(0.8).then(|| below(MemoryNamespace::SHARDS)));
            if chance(0.05) {
                namespace.set_losing_changes(true);
                sleep(Duration::from_millis(below(500))).await;
                namespace.set_losing_changes(false);
            }
        }
        namespace.set_slow_shard(None);
    };
    let watched = RefCell::default();
    let watch = join_all((0..6).map(async |index| {
        sleep(Duration::from_millis(below(3000))).await;
        clients.watch(index % PROCESSES, &watched).await;
    }));
    let calls = async {
        join4(all, disturb_keys, nodes, changes).await;
        namespace.clear_fault();
        scene.until_ready().await;
        sleep(Duration::from_millis(LATE)).await;
        for client in 0..PROCESSES {
            for key in KEYS {
                while !clients.get(client, key).await {
                    sleep(Duration::from_millis(500)).await;
                }
            }
        }
    };
    // Watchers never end
    select(pin!(calls), pin!(watch)).await;
    check_keys(&clients.events.borrow(), Duration::ZERO).unwrap_or_else(|wrong| panic!("{wrong}"));
    let last = clients.last();
    for watched in &*watched.borrow() {
        check_watch(watched, &last, |key, start, end| is_in(order, key, start, end)).unwrap_or_else(
            |wrong| {
                let heard: Vec<_> =
                    watched.heard.iter().map(|(at, heard)| format!("  {at:?}: {heard:?}")).collect();
                panic!(
                    "{wrong}\n{:?}, {order:?}, since {:?}\n{}",
                    (&watched.key, watched.is_prefix, watched.with_current),
                    watched.since,
                    heard.join("\n")
                );
            },
        );
    }
}

#[compio_sim::test]
async fn test_all_answers_can_be_true() {
    run(Faults::default()).await;
}

#[compio_sim::test]
async fn test_all_answers_can_be_true_while_the_store_loses_some() {
    run(Faults { answers: true, ..Faults::default() }).await;
}

#[compio_sim::test]
async fn test_all_answers_can_be_true_while_nodes_fail() {
    run(Faults { answers: true, nodes: true, ..Faults::default() }).await;
}

#[compio_sim::test]
async fn test_watchers_hear_the_last_change_although_shards_are_slow() {
    run(Faults { changes: true, ..Faults::default() }).await;
}

#[compio_sim::test]
async fn test_all_answers_can_be_true_while_all_fails() {
    run(Faults { answers: true, nodes: true, changes: true, ..Faults::default() }).await;
}

#[compio_sim::test]
#[ignore = "a new key may come back after it was deleted when the store repeats its write"]
async fn test_all_answers_can_be_true_if_the_store_repeats_new_keys() {
    run(Faults { answers: true, repeats_new: true, ..Faults::default() }).await;
}

/// Returns a client that has put `one` under `a`, and another one.
async fn two(scene: &ObjectScene, namespace: &MemoryNamespace) -> (Ouroblob, Ouroblob, i64) {
    let open = |identity| {
        let keys = namespace.connect(identity);
        Ouroblob::new(scene.client.clone(), scene.store.connect(), keys, Uuid::from_u128(1))
    };
    let (one, other) = (open("one"), open("other"));
    let version = one.put("a", "one").await.expect("nothing fails yet").version.id;
    (one, other, version)
}

async fn text(ouroblob: &Ouroblob) -> Option<String> {
    let found = ouroblob.get("a").await.expect("reads don't fail")?;
    let bytes = found.value.bytes().await.expect("the nodes work");
    Some(String::from_utf8(bytes.to_vec()).expect("it is text"))
}

async fn wait(ms: u64) {
    sleep(Duration::from_millis(ms)).await;
}

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

#[compio_sim::test]
async fn test_a_put_whose_answer_is_lost_does_not_come_back() {
    let (scene, namespace) = (ObjectScene::start(3, 3).await, MemoryNamespace::new(KeyOrder::Natural));
    let (one, other, _) = two(&scene, &namespace).await;
    namespace.fail_write(0, KeyFault::Lost(ms(3000)));
    let others = async {
        wait(1000).await;
        assert_eq!(text(&other).await.as_deref(), Some("two"));
        other.delete("a").await.expect("it is there");
    };
    let (put, ()) = join(one.put("a", "two").into_future(), others).await;
    assert!(matches!(put, Err(Error::Unknown(_))), "{put:?}");
    assert_eq!(text(&other).await, None);
}

#[compio_sim::test]
async fn test_no_conflict_if_an_earlier_try_was_done() {
    let (scene, namespace) = (ObjectScene::start(3, 3).await, MemoryNamespace::new(KeyOrder::Natural));
    let (one, other, version) = two(&scene, &namespace).await;
    // It is done while the second try is on its way
    namespace.fail_write(0, KeyFault::Late { answer: ms(1000), done: ms(1020) });
    let others = async {
        wait(500).await;
        namespace.fail_write(0, KeyFault::Slow(ms(90)));
        while text(&other).await.as_deref() != Some("two") {
            wait(1).await;
        }
        other.put("a", "three").await.expect("nothing fails here");
    };
    let (put, ()) = join(one.put("a", "two").if_version(version).into_future(), others).await;
    assert!(matches!(put, Err(Error::Unknown(_))), "{put:?}");
}

#[compio_sim::test]
async fn test_no_conflict_if_a_delete_was_done() {
    let (scene, namespace) = (ObjectScene::start(3, 3).await, MemoryNamespace::new(KeyOrder::Natural));
    let (one, other, version) = two(&scene, &namespace).await;
    namespace.fail_write(0, KeyFault::Repeated(ms(3000)));
    let others = async {
        wait(1000).await;
        for value in ["two", "three"] {
            other.put("a", value).await.expect("nothing fails here");
        }
    };
    let (deleted, ()) = join(one.delete("a").if_version(version).into_future(), others).await;
    assert!(matches!(deleted, Err(Error::Unknown(_))), "{deleted:?}");
    assert_eq!(text(&other).await.as_deref(), Some("three"));
}

#[compio_sim::test]
async fn test_a_new_key_that_is_late_does_not_come_back() {
    let (scene, namespace) = (ObjectScene::start(3, 3).await, MemoryNamespace::new(KeyOrder::Natural));
    let (one, other, _) = two(&scene, &namespace).await;
    other.delete("a").await.expect("it is there");
    namespace.fail_write(0, KeyFault::Late { answer: ms(100), done: ms(2000) });
    let put = one.put("a", "two").if_absent().await;
    if put.is_ok() {
        other.delete("a").await.expect("it is there");
        wait(3000).await;
        assert_eq!(text(&other).await, None, "it was deleted");
    } else {
        assert!(matches!(put, Err(Error::Unknown(_))), "{put:?}");
    }
}

#[compio_sim::test]
async fn test_only_one_of_two_equal_updates_is_done() {
    let (scene, namespace) = (ObjectScene::start(3, 3).await, MemoryNamespace::new(KeyOrder::Natural));
    let (one, other, version) = two(&scene, &namespace).await;
    // Also if the store is slow, so that both are in doubt
    for fault in [None, Some(KeyFault::Slow(ms(500)))] {
        if let Some(fault) = fault {
            namespace.fail_write(0, fault);
        }
        let version = if fault.is_none() {
            version
        } else {
            one.head("a").await.expect("works").expect("it is there").version.id
        };
        let update = |client: &Ouroblob| client.update("a").attribute("state", "taken").if_version(version);
        let (first, second) = join(update(&one).into_future(), update(&other).into_future()).await;
        let done = [&first, &second].into_iter().filter(|result| result.is_ok()).count();
        let refused =
            [&first, &second].into_iter().filter(|result| matches!(result, Err(Error::Conflict { .. })));
        assert_eq!((done, refused.count()), (1, 1), "{first:?}, {second:?}");
    }
}

#[compio_sim::test]
async fn test_a_put_never_returns_the_version_of_others() {
    let (scene, namespace) = (ObjectScene::start(3, 3).await, MemoryNamespace::new(KeyOrder::Natural));
    let (one, other, _) = two(&scene, &namespace).await;
    namespace.fail_write(0, KeyFault::Lost(ms(3000)));
    let others = async {
        wait(1000).await;
        other.update("a").attribute("by", "other").await.expect("nothing fails here");
    };
    let (put, ()) = join(one.put("a", "two").into_future(), others).await;
    assert!(matches!(put, Err(Error::Unknown(_))), "{put:?}");
    assert_eq!(text(&other).await.as_deref(), Some("two"));
}

#[compio_sim::test]
async fn test_a_conflict_is_sure_if_the_writes_since_are_known() {
    let (scene, namespace) = (ObjectScene::start(3, 3).await, MemoryNamespace::new(KeyOrder::Natural));
    let (one, other, version) = two(&scene, &namespace).await;
    namespace.fail_write(0, KeyFault::Slow(ms(3000)));
    let others = async {
        wait(1000).await;
        for value in ["two", "three", "four"] {
            other.put("a", value).await.expect("nothing fails here");
        }
    };
    let (put, ()) = join(one.put("a", "mine").if_version(version).into_future(), others).await;
    assert!(matches!(put, Err(Error::Conflict { .. })), "{put:?}");
    assert_eq!(text(&other).await.as_deref(), Some("four"));
}
