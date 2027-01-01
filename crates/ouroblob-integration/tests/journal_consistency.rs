//! Clients that append to a journal, read, follow and trim it, while the store of the keys loses
//! answers, and nodes fail. No record is lost or comes twice, and all see the same order.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::cell::RefCell;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use compio::time::timeout;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::StreamExt;
use futures_util::future::join;
use futures_util::future::join_all;
use ouroblob::Error;
use ouroblob::Journal;
use ouroblob::Ouroblob;
use ouroblob::Sequence;
use ouroblob::objects::Client;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::trust;
use ouroblob_meta::KeyFault;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::MemoryNamespace;
use ouroblob_test_history::JournalAnswer;
use ouroblob_test_history::JournalCall;
use ouroblob_test_history::JournalEvent;
use ouroblob_test_history::check_journal;
use ouroblob_types::Uuid;

const PROCESSES: usize = 3;
const MINUTE: Duration = Duration::from_secs(60);

struct Log {
    start: Instant,
    now: Cell<Duration>,
    records: Cell<u64>,
    events: RefCell<Vec<JournalEvent>>,
}

impl Log {
    /// Returns the time since the start, but never the same twice.
    fn now(&self) -> Duration {
        self.now.set(self.start.elapsed().max(self.now.get() + Duration::from_nanos(1)));
        self.now.get()
    }

    fn note(&self, client: usize, start: Duration, call: JournalCall, answer: JournalAnswer) {
        let end = self.now();
        self.events.borrow_mut().push(JournalEvent { client, start, end, call, answer });
    }

    /// Returns a number that somebody has got.
    fn known(&self) -> u64 {
        let events = self.events.borrow();
        let numbers = events.iter().rev().filter_map(|event| match event.answer {
            JournalAnswer::Appended(number) => Some(number),
            _ => None,
        });
        numbers.take(30).nth(below(30) as usize).unwrap_or(0)
    }

    /// Appends some records at once, and waits for them.
    async fn append(&self, client: usize, journal: &Journal) {
        join_all((0..=below(4)).map(|_| {
            self.records.update(|records| records + 1);
            let record = self.records.get();
            // Of all sizes, so that bundles have several chunks, or records several bundles
            let mut data = record.to_string().into_bytes();
            data.resize(data.len() + below(if chance(0.005) { 5 << 20 } else { 2000 }) as usize, b' ');
            // The order is that of the calls, not of the waiting
            let (start, append) = (self.now(), journal.append(data));
            async move {
                let answer = match append.await {
                    Ok(Sequence(number)) => JournalAnswer::Appended(number),
                    Err(Error::Unavailable(_)) => JournalAnswer::NothingDone,
                    Err(Error::Unknown(_)) => JournalAnswer::Unknown,
                    Err(error) => panic!("nobody has asked for this: {error}"),
                };
                self.note(client, start, JournalCall::Append(record), answer);
            }
        }))
        .await;
    }

    /// Reads to the end, or follows for a while. Returns whether nothing has failed.
    async fn read(&self, client: usize, journal: &Journal, from: u64, follow: Option<Duration>) -> bool {
        let start = self.now();
        let (call, mut entries) = match follow {
            Some(_) => (JournalCall::Follow(from), journal.follow(Sequence(from))),
            None => (JournalCall::Read(from), journal.read(Sequence(from))),
        };
        let (mut found, mut failure) = (Vec::new(), None);
        let read = async {
            while let Some(entry) = entries.next().await {
                match entry {
                    Ok(entry) => found.push((entry.sequence.0, number(&entry.value))),
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
        };
        match follow {
            Some(time) => _ = timeout(time, read).await,
            None => read.await,
        }
        let answer = match failure {
            None => JournalAnswer::Entries(found),
            Some(Error::Trimmed { first }) => JournalAnswer::Trimmed(found, first.0),
            Some(Error::Unavailable(_)) => JournalAnswer::Broken(found),
            Some(error) => panic!("reading from {from} has failed after {:?}: {error}", found.last()),
        };
        let is_right = matches!(answer, JournalAnswer::Entries(_));
        self.note(client, start, call, answer);
        is_right
    }

    async fn trim(&self, client: usize, journal: &Journal) {
        let (start, before) = (self.now(), self.known());
        let answer = match journal.trim(Sequence(before)).await {
            Ok(()) => JournalAnswer::Done,
            Err(Error::Unavailable(_)) => JournalAnswer::NothingDone,
            Err(_) => JournalAnswer::Unknown,
        };
        self.note(client, start, JournalCall::Trim(before), answer);
    }
}

/// Returns the number that a record begins with.
fn number(record: &Bytes) -> u64 {
    std::str::from_utf8(record).expect("it is text").trim_end().parse().expect("it is a number")
}

fn up_to(time: Duration) -> Duration {
    time.mul_f64(below(1000) as f64 / 1000.0)
}

/// Oxia's client gives up after 30 seconds, but a write can still be done long after that.
fn random_fault() -> KeyFault {
    let answer = up_to(if chance(0.5) { Duration::from_millis(60) } else { MINUTE / 2 });
    let late = up_to(if chance(0.7) { Duration::from_secs(5) } else { 8 * MINUTE });
    match below(5) {
        0 => KeyFault::Repeated(answer.max(Duration::from_millis(100))),
        1 => KeyFault::Lost(answer),
        2 => KeyFault::Dropped(answer),
        3 => KeyFault::Slow(up_to(Duration::from_millis(60))),
        _ => KeyFault::Late { answer, done: answer + late },
    }
}

async fn run(fails: bool, fails_nodes: bool) {
    let scene = ObjectScene::start(4, 3).await;
    let namespace =
        MemoryNamespace::new(if chance(0.5) { KeyOrder::Natural } else { KeyOrder::Hierarchical });
    let open = |process: usize| {
        let meta = scene.store.connect();
        let client = Client::new(MemoryCatalog::new(meta.clone()), meta.clone(), "a").with_trust(trust());
        let keys = namespace.connect(&format!("process {process}"));
        Ouroblob::new(client, meta, keys, Uuid::from_u128(1)).journal("a/log")
    };
    let journals: Vec<_> = (0..PROCESSES).map(open).collect();
    let (now, records, events) = Default::default();
    let log = Log { start: Instant::now(), now, records, events };
    let is_over = Cell::new(false);

    let clients = join_all((0..5).map(async |index| {
        let (client, journal) = (index % PROCESSES, &journals[index % PROCESSES]);
        for _ in 0..15 {
            // Now and then so long that something can be trimmed
            sleep(up_to(if chance(0.8) { Duration::from_secs(1) } else { 4 * MINUTE })).await;
            match below(20) {
                0..12 => log.append(client, journal).await,
                12..15 => _ = log.read(client, journal, 0, None).await,
                15..17 => _ = log.read(client, journal, log.known(), None).await,
                17 => _ = log.read(client, journal, log.known(), Some(up_to(5 * MINUTE))).await,
                _ => log.trim(client, journal).await,
            }
        }
    }));
    let clients = async {
        clients.await;
        is_over.set(true);
    };
    let disturb = async {
        while fails && !is_over.get() {
            sleep(up_to(Duration::from_secs(20))).await;
            namespace.set_losing_changes(chance(0.1));
            if chance(0.1) {
                namespace.set_away(true);
                sleep(up_to(Duration::from_secs(5))).await;
                namespace.set_away(false);
            }
            // Sometimes all fail for a while, so that a bundle has no answer after its three tries
            let end = Instant::now() + if chance(0.3) { up_to(2 * MINUTE) } else { Duration::ZERO };
            loop {
                namespace.clear_fault();
                namespace.fail_write(0, random_fault());
                sleep(up_to(Duration::from_millis(200))).await;
                if Instant::now() >= end {
                    break;
                }
            }
        }
        namespace.set_losing_changes(false);
    };
    let nodes = async {
        while fails_nodes && !is_over.get() {
            sleep(up_to(MINUTE)).await;
            let node = &scene.nodes[below(4) as usize];
            node.kill();
            sleep(up_to(Duration::from_secs(20))).await;
            node.restart();
        }
    };
    // This one hears all until the end
    let follower = async {
        while !is_over.get() {
            log.read(0, &journals[0], 0, Some(up_to(20 * MINUTE))).await;
            sleep(up_to(Duration::from_secs(1))).await;
        }
    };
    join(clients, join(pin!(disturb), join(nodes, follower))).await;
    namespace.clear_fault();
    scene.until_ready().await;
    // Nothing comes any more after that
    sleep(9 * MINUTE).await;
    for (client, journal) in journals.iter().enumerate() {
        while !log.read(client, journal, 0, None).await {
            sleep(Duration::from_secs(1)).await;
        }
    }
    if let Err(wrong) = check_journal(&log.events.borrow()) {
        let events = log.events.borrow();
        let appends = events.iter().filter(|event| !matches!(event.answer, JournalAnswer::Entries(_)));
        let appends: Vec<_> = appends.map(|event| format!("  {event:?}")).collect();
        panic!("{wrong}\n{}", appends.join("\n"));
    }
}

#[compio_sim::test]
async fn test_all_readers_see_all_records() {
    run(false, false).await;
}

#[compio_sim::test]
async fn test_all_readers_see_all_records_while_the_store_loses_answers() {
    run(true, false).await;
}

#[compio_sim::test]
async fn test_all_readers_see_all_records_while_nodes_fail() {
    run(true, true).await;
}
