//! Journals, on nodes that work.
#![cfg(compio_sim)]

use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::join;
use futures_util::future::join_all;
use ouroblob::Entries;
use ouroblob::Error;
use ouroblob::Journal;
use ouroblob::Ouroblob;
use ouroblob::Result;
use ouroblob::Sequence;
use ouroblob_catalog::ValueRecord;
use ouroblob_integration::ObjectScene;
use ouroblob_meta::KeyFault;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::Keys;
use ouroblob_meta::MemoryKeys;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::Nearest;
use ouroblob_types::Uuid;

/// The most bytes in a record.
const MAX_RECORD: usize = 8 << 20;
const MINUTE: Duration = Duration::from_secs(60);

/// A client, and what else is needed. All journals here have the name `a`.
struct Setup {
    scene: ObjectScene,
    namespace: MemoryNamespace,
    keys: MemoryKeys,
    ouroblob: Ouroblob,
    journal: Journal,
}

async fn start(order: KeyOrder) -> Setup {
    let scene = ObjectScene::start(3, 3).await;
    let namespace = MemoryNamespace::new(order);
    let keys = namespace.connect("client");
    let ouroblob =
        Ouroblob::new(scene.client.clone(), scene.store.connect(), keys.clone(), Uuid::from_u128(1));
    let journal = ouroblob.journal("a");
    Setup { scene, namespace, keys, ouroblob, journal }
}

fn key(number: u64) -> String {
    format!("a:journal-{number:020}")
}

fn place() -> KeyPlace {
    KeyPlace { partition: Some("a".to_owned()), index: None }
}

/// Writes a value that isn't from a journal.
fn put(key: &str) -> KeyPut {
    let value = ValueRecord::default().encode(&[]).into();
    KeyPut { key: key.to_owned(), value, partition: Some("a".to_owned()), ..KeyPut::default() }
}

/// Runs a test that takes longer than an hour of the simulated clock.
fn long<F: Future<Output = ()> + 'static>(name: &str, test: fn() -> F) {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run(name, test);
}

/// Appends them at once, so that they are in one bundle.
async fn append(journal: &Journal, records: &[&'static str]) -> Vec<u64> {
    let all = join_all(records.iter().map(|record| journal.append(*record))).await;
    all.into_iter().map(|stored| stored.expect("the nodes work").0).collect()
}

/// Reads all, with their numbers.
async fn all(entries: Entries) -> Result<Vec<(u64, String)>> {
    let entry = |entry: ouroblob::Entry| (entry.sequence.0, String::from_utf8_lossy(&entry.value).into());
    entries.map_ok(entry).try_collect().await
}

fn numbered(records: &[(u64, &str)]) -> Vec<(u64, String)> {
    records.iter().map(|(number, record)| (*number, (*record).to_owned())).collect()
}

/// Stores a bundle again, as a second try does whose first one was not lost.
async fn again(keys: &MemoryKeys, number: u64, count: u64) {
    let found = keys.get(&key(number), Nearest::Equal, &place()).await.expect("works").expect("it is there");
    keys.put(KeyPut { value: found.value, steps: vec![count], ..put("a:journal") }).await.expect("works");
}

/// Lets so many writes have no answer, and lets them all be done after this time.
async fn hold(namespace: &MemoryNamespace, writes: usize, done: Duration) {
    let fault = KeyFault::Late { answer: Duration::from_millis(5), done };
    for _ in 0..writes {
        namespace.fail_write(0, fault);
        while namespace.clear_fault() {
            namespace.fail_write(0, fault);
            sleep(Duration::from_millis(1)).await;
        }
    }
}

/// Waits until an entry comes, for at most a moment.
async fn soon(entries: &mut Entries) -> Option<Result<ouroblob::Entry>> {
    compio::time::timeout(Duration::from_millis(500), entries.next()).await.ok().flatten()
}

#[compio_sim::test]
async fn test_what_is_appended_comes_back_in_order() {
    let Setup { keys, ouroblob, journal, scene: _scene, .. } = &start(KeyOrder::Hierarchical).await;
    assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), []);
    assert_eq!(all(journal.read(Sequence(1))).await.expect("works"), []);
    assert!(matches!(all(journal.read(Sequence(2))).await, Err(Error::Restarted)));
    journal.trim(Sequence::END).await.expect("there is nothing to do");

    assert_eq!(append(journal, &["a", "", "c"]).await, [1, 2, 3]);
    let (d, e) = (journal.append("d"), ouroblob.journal("a").append("e"));
    let other = ouroblob.journal("a/c").append("x").await.expect("works");
    // Even if somebody waits for the last one first
    let numbers = (e.await.expect("works"), d.await.expect("works"), other);
    assert_eq!(numbers, (Sequence(5), Sequence(4), Sequence(1)));
    let expected = numbered(&[(1, "a"), (2, ""), (3, "c"), (4, "d"), (5, "e")]);
    for from in 0..=6 {
        let found = all(journal.read(Sequence(from))).await.expect("works");
        assert_eq!(found, expected[from.max(1) as usize - 1..]);
    }
    assert!(matches!(all(journal.read(Sequence(7))).await, Err(Error::Restarted)));
    assert_eq!(all(journal.read(Sequence::END)).await.expect("works"), []);
    assert_eq!(keys.list("", "", &place()).await.expect("works").count().await, 2);

    // Many entries, so that they are looked up in several steps
    for _ in 0..300 {
        journal.append("f").await.expect("works");
    }
    let found = all(journal.read(Sequence(2))).await.expect("works");
    assert!(found.iter().map(|(number, _)| *number).eq(2..=305));
}

#[compio_sim::test]
async fn test_a_bundle_has_only_so_much() {
    let Setup { keys, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
    let sizes = [MAX_RECORD, 5 << 20, 3 << 20, 0, MAX_RECORD - 9, 0, 0];
    let waiting: Vec<_> = sizes.iter().map(|size| journal.append(vec![7; *size])).collect();
    let too_large = journal.append(vec![7; MAX_RECORD + 1]).await;
    assert!(matches!(too_large, Err(Error::TooLarge { limit: 8_388_608 })), "{too_large:?}");
    // Nobody waits for this one
    drop(journal.append("never"));
    let numbers = join_all(waiting).await.into_iter().map(|stored| stored.expect("works").0);
    assert!(numbers.eq(1..=7));
    let found: Vec<_> = keys.list("", "", &place()).await.expect("works").try_collect().await.expect("works");
    // 5 and 3 MiB would fit without the table, and the one with 9 bytes less just does with it
    assert_eq!(found, [1, 2, 4, 5, 7].map(key));
    let entries: Vec<_> = journal.read(Sequence::START).try_collect().await.expect("works");
    assert!(entries.iter().map(|entry| entry.value.len()).eq(sizes));

    let small = join_all((0..=1 << 16).map(|_| journal.append(""))).await;
    let last = small.last().and_then(|last| last.as_ref().ok());
    assert_eq!(last, Some(&Sequence(8 + (1 << 16))));
    let full = keys.get(&key(7 + (1 << 16)), Nearest::Equal, &place()).await.expect("works");
    assert!(full.is_some());
}

#[compio_sim::test]
async fn test_what_waits_behind_a_failure_fails_too() {
    let Setup { namespace, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
    append(journal, &["a"]).await;
    let sent = [journal.append("b"), journal.append("c")];
    sleep(Duration::from_micros(1)).await;
    let behind = journal.append("d");
    namespace.set_away(true);
    for stored in join_all(sent).await {
        assert!(matches!(&stored, Err(Error::Unknown(_))), "{stored:?}");
    }
    let behind = behind.await;
    let is_told = matches!(&behind, Err(Error::Unavailable(reason)) if reason.contains("before it"));
    assert!(is_told, "{behind:?}");
    assert!(all(journal.read(Sequence::START)).await.is_err());
    namespace.set_away(false);
    assert_eq!(append(journal, &["e"]).await, [2]);
    assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), numbered(&[(1, "a"), (2, "e")]));
}

#[compio_sim::test]
async fn test_a_follower_gets_what_comes_later() {
    let Setup { namespace, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
    let mut from_start = journal.follow(Sequence::START);
    assert!(soon(&mut from_start).await.is_none());
    append(journal, &["a", "b"]).await;
    let mut from_end = journal.follow(Sequence::END);
    assert!(soon(&mut from_end).await.is_none());
    let mut from_later = journal.follow(Sequence(3));
    assert!(soon(&mut from_later).await.is_none());
    append(journal, &["c", "d"]).await;
    append(journal, &["e"]).await;
    let started = Instant::now();
    for (entries, first) in [(&mut from_start, 1), (&mut from_end, 3), (&mut from_later, 3)] {
        for number in first..=5 {
            let entry = entries.next().await.expect("it never ends").expect("works");
            assert_eq!(entry.sequence, Sequence(number));
        }
    }
    assert!(started.elapsed() < Duration::from_millis(500), "it was told: {:?}", started.elapsed());
    namespace.set_away(true);
    let ended = from_end.next().await;
    assert!(matches!(ended, Some(Err(Error::Unavailable(_)))), "{ended:?}");
    assert!(from_end.next().await.is_none());
}

#[compio_sim::test]
async fn test_a_bundle_that_came_twice_is_shown_once() {
    let Setup { keys, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
    append(journal, &["a"]).await;
    append(journal, &["b", "c"]).await;
    append(journal, &["d"]).await;
    again(keys, 3, 2).await;
    append(journal, &["e"]).await;
    again(keys, 1, 1).await;
    let expected = numbered(&[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (7, "e")]);
    for from in 0..=9 {
        let expected: Vec<_> = expected.iter().filter(|(number, _)| *number >= from).cloned().collect();
        assert_eq!(all(journal.read(Sequence(from))).await.expect("works"), expected, "from {from}");
    }
    // The first one was there before it began
    let mut entries = journal.follow(Sequence::END);
    assert!(soon(&mut entries).await.is_none());
    again(keys, 4, 1).await;
    append(journal, &["f"]).await;
    let entry = entries.next().await.expect("it never ends").expect("works");
    assert_eq!((entry.sequence, &entry.value[..]), (Sequence(10), &b"f"[..]));
}

#[compio_sim::test]
async fn test_what_is_trimmed_under_a_reader_is_told() {
    let Setup { keys, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
    for _ in 0..400 {
        append(journal, &["a", "b"]).await;
    }
    // A piece without any place, as if the data were deleted
    let lose = async |number: u64| {
        let found = keys.get(&key(number), Nearest::Equal, &place()).await.expect("works");
        let mut value = ValueRecord::decode("a", &found.expect("it is there").value).expect("it is ours");
        value.pieces[0].extents.clear();
        value.pieces[0].id = Uuid::from_u128(1);
        keys.put(KeyPut { value: value.encode(&[]).into(), ..put(&key(number)) }).await.expect("works");
    };
    // One that knows the entries already, and finds that the data of one is gone, one that must look
    // for the next ones, and one that has read nothing so far
    lose(100).await;
    let mut early = journal.read(Sequence(1));
    let mut late = journal.follow(Sequence(101));
    for (entries, first) in [(&mut early, 1), (&mut late, 101)] {
        for number in first..first + 5 {
            assert_eq!(entries.next().await.expect("it goes on").expect("works").sequence, Sequence(number));
        }
    }
    let mut fresh = journal.read(Sequence::START);
    fresh.next().await.expect("it goes on").expect("works");
    append(journal, &["c", "d"]).await;
    keys.delete_range(&key(0), &key(802), Some("a")).await.expect("works");
    for (mut entries, before) in [(early, 98), (late, 612), (fresh, 98)] {
        let mut last = 0;
        let ended = loop {
            match entries.next().await {
                Some(Ok(entry)) => last = entry.sequence.0,
                ended => break ended,
            }
        };
        assert!(last <= before, "{last}");
        let first = Sequence(801);
        assert!(matches!(ended, Some(Err(Error::Trimmed { first: is })) if is == first), "{ended:?}");
        assert!(entries.next().await.is_none());
    }
    let trimmed = all(journal.read(Sequence(1))).await;
    assert!(matches!(trimmed, Err(Error::Trimmed { first: Sequence(801) })), "{trimmed:?}");
    let left = numbered(&[(801, "c"), (802, "d")]);
    assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), left);

    // The data alone is gone, and the entry isn't
    lose(802).await;
    let lost = all(journal.read(Sequence::START)).await;
    assert!(matches!(lost, Err(Error::Lost { next: Sequence(803) })), "{lost:?}");
    append(journal, &["e"]).await;
    assert_eq!(all(journal.read(Sequence(803))).await.expect("works"), numbered(&[(803, "e")]));
}

/// Whatever comes twice, and whenever, all readers show the same.
#[test]
fn test_all_readers_show_the_same() {
    long("all_readers", || async {
        let Setup { keys, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
        let mut follow = journal.follow(Sequence::START);
        // Each bundle with its number and its records
        let (mut followed, mut last, mut shown) = (Vec::new(), Vec::<(u64, u64)>::new(), 0);
        for round in 0..40 {
            let count = 1 + below(3);
            let records = (0..count).map(|index| journal.append(format!("{round} {index}")));
            let stored = join_all(records).await.pop().expect("there is one").expect("works").0;
            last.push((stored, count));
            shown += count;
            sleep(Duration::from_secs(below(200))).await;
            while chance(0.33) {
                let index = last.len() - 1 - below(last.len().min(5) as u64) as usize;
                let (number, count) = last[index];
                again(keys, number, count).await;
                sleep(Duration::from_secs(below(60))).await;
            }
            while let Some(entry) = soon(&mut follow).await {
                let entry = entry.expect("works");
                followed.push((entry.sequence.0, String::from_utf8_lossy(&entry.value).into_owned()));
            }
            let from = below(followed.last().map_or(1, |(last, _)| last + 2));
            let expected: Vec<_> = followed.iter().filter(|(number, _)| *number >= from).cloned().collect();
            assert_eq!(all(journal.read(Sequence(from))).await.expect("works"), expected, "from {from}");
        }
        assert_eq!(followed.len() as u64, shown);
    });
}

#[test]
fn test_trim_keeps_what_tells_a_second_copy() {
    long("trim_keeps", || async {
        let Setup { keys, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
        for _ in 0..30 {
            append(journal, &["a", "b"]).await;
            sleep(MINUTE - Duration::from_secs(1)).await;
        }
        let first = async || all(journal.read(Sequence::START)).await.expect("works")[0].0;
        for (before, left) in [(20, 19), (30, 29), (5, 29)] {
            journal.trim(Sequence(before)).await.expect("works");
            assert_eq!(first().await, left);
        }
        // Until ten minutes before the last one, as a second copy can still come
        journal.trim(Sequence::END).await.expect("works");
        assert_eq!(first().await, 39);

        // A second copy is hidden, however late it comes
        again(keys, 60, 2).await;
        sleep(MINUTE * 11).await;
        again(keys, 60, 2).await;
        assert_eq!(all(journal.read(Sequence(61))).await.expect("works"), []);
        // The first one that is left doesn't count, and tells that others were before it
        keys.delete_range(&key(0), &key(64), Some("a")).await.expect("works");
        let trimmed = all(journal.read(Sequence(50))).await;
        assert!(matches!(trimmed, Err(Error::Trimmed { first: Sequence(63) })), "{trimmed:?}");
        // However long nothing came, the last one stays, and the numbers go on
        sleep(MINUTE * 100).await;
        append(journal, &["c"]).await;
        journal.trim(Sequence::END).await.expect("works");
        assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), numbered(&[(65, "c")]));
        assert_eq!(append(journal, &["d"]).await, [66]);
    });
}

#[compio_sim::test]
async fn test_other_keys_and_names() {
    for order in [KeyOrder::Natural, KeyOrder::Hierarchical] {
        let Setup { keys, ouroblob, journal, scene: _scene, .. } = &start(order).await;
        for name in ["", "__ouroblob/a", "a:journal-1", "a:journal-"] {
            let journal = ouroblob.journal(name);
            assert!(matches!(journal.append("a").await, Err(Error::Invalid(_))), "{name:?}");
            assert!(matches!(journal.trim(Sequence(1)).await, Err(Error::Invalid(_))), "{name:?}");
            for entries in [journal.read(Sequence::START), journal.follow(Sequence::END)] {
                assert!(matches!(all(entries).await, Err(Error::Invalid(_))), "{name:?}");
            }
        }
        // They are in its shard, and some are before the first entry, some behind the last
        for other in [
            "a",
            "a-",
            "a-00000000000000000001",
            "a-1",
            "a-9",
            "a:journal",
            "a:journal-9999999999999999999",
            "a:journal-99999999999999999999",
            "b",
            "Z",
        ] {
            keys.put(put(other)).await.expect("works");
        }
        // Oxia would go on with their numbers if they were between the entries
        for name in ["a-1", "a-0", "a:journal1", "a:", "a:journa", "a:journal/0"] {
            assert_eq!(append(&ouroblob.journal(name), &["x"]).await, [1], "{name:?}");
        }
        assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), [], "{order:?}");
        append(journal, &["a", "b"]).await;
        append(journal, &["c"]).await;
        let expected = numbered(&[(1, "a"), (2, "b"), (3, "c")]);
        for from in 0..=4 {
            let found = all(journal.read(Sequence(from))).await.expect("works");
            assert_eq!(found, expected[from.max(1) as usize - 1..], "{order:?}");
        }
        let mut follow = journal.follow(Sequence::END);
        assert!(soon(&mut follow).await.is_none());
        assert_eq!(append(journal, &["d"]).await, [4]);
        assert_eq!(follow.next().await.expect("it never ends").expect("works").sequence, Sequence(4));

        // One that somebody else has made doesn't count
        keys.put(put(&key(5))).await.expect("works");
        assert_eq!(append(journal, &["e"]).await, [6]);
        let found = all(journal.read(Sequence(4))).await.expect("works");
        assert_eq!(found, numbered(&[(4, "d"), (6, "e")]));
    }
}

/// What has had no answer, and what comes behind it.
#[compio_sim::test]
async fn test_a_bundle_without_an_answer_comes_once_or_never_and_in_order() {
    for (arrives, comes) in [(3, true), (7, false)] {
        let Setup { namespace, ouroblob, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
        append(journal, &["a"]).await;
        // All tries are still on their way
        let (unknown, ()) = join(journal.append("b"), hold(namespace, 3, MINUTE * arrives)).await;
        assert!(matches!(unknown, Err(Error::Unknown(_))), "{unknown:?}");
        let started = Instant::now();
        // Another one of the same client keeps the order, too, but another client doesn't wait
        let next = ouroblob.journal("a").append("c");
        let other = Ouroblob::new(
            _scene.client.clone(),
            _scene.store.connect(),
            namespace.connect("other"),
            Uuid::from_u128(1),
        );
        assert_eq!(append(&other.journal("a"), &["x"]).await, [2]);
        let arrive = async {
            sleep(MINUTE * arrives).await;
            // They have come one after the other, and a reader begins in between
            all(journal.read(Sequence(4))).await.expect("works")
        };
        let next = async { (next.await, started.elapsed()) };
        let ((next, waited), between) = join(next, arrive).await;
        assert!(waited < MINUTE * 6 + Duration::from_secs(5), "{waited:?}");
        assert!(waited > MINUTE * if comes { 3 } else { 5 }, "{waited:?}");
        // One that is held for longer than it waits comes behind
        let c = if comes { 6 } else { 3 };
        assert_eq!(next.expect("works"), Sequence(c));
        assert!(between.iter().all(|(_, value)| value == "c"), "{between:?}");
        let mut expected = numbered(&[(1, "a"), (2, "x"), (c, "c")]);
        if comes {
            expected.insert(2, (3, "b".to_owned()));
        }
        assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), expected);
    }
}

#[test]
fn test_a_wrong_clock_costs_no_record_and_doubles_none() {
    long("wrong_clock", || async {
        // Without any answer, it doesn't even know that the clock is wrong
        for (off, held) in [(-10_i64, 1), (10, 1), (-10, 3), (10, 3)] {
            let Setup { scene, namespace, journal, .. } = &start(KeyOrder::Natural).await;
            // That of the cluster, which is asked first
            scene.store.set_clock_off(off * 60_000);
            // It is written anew at once, as the first one doesn't count
            assert_eq!(append(journal, &["a"]).await, [2]);
            assert_eq!(append(journal, &["b"]).await, [3]);
            assert_eq!(all(journal.read(Sequence(1))).await.expect("works"), numbered(&[(2, "a"), (3, "b")]));

            // Without an answer, nobody knows whether another one still comes, and then counts
            let client = Ouroblob::new(
                scene.client.clone(),
                scene.store.connect(),
                namespace.connect("other"),
                Uuid::from_u128(1),
            );
            let other = client.journal("a");
            // If the clock was ahead, this one counts just when it comes, and must not come behind the next
            let (unknown, ()) = join(other.append("c"), hold(namespace, held, MINUTE * 12)).await;
            assert!(matches!(unknown, Err(Error::Unknown(_))), "{unknown:?}");
            other.append("d").await.expect("the answers tell the time");
            sleep(MINUTE * 13).await;
            let found = all(journal.read(Sequence(4))).await.expect("works");
            let found: Vec<_> = found.iter().map(|(_, value)| &value[..]).collect();
            assert_eq!(found, if off > 0 { vec!["c", "d"] } else { vec!["d"] }, "{off} minutes, {held} held");
        }
    });
}

#[compio_sim::test]
async fn test_readers_are_told_that_a_journal_was_deleted() {
    let Setup { ouroblob, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
    for _ in 0..300 {
        append(journal, &["a"]).await;
    }
    // One in the middle, one that waits for the next one, and one that has read nothing
    let mut reading = journal.read(Sequence(1));
    reading.next().await.expect("it goes on").expect("works");
    let mut waiting = journal.follow(Sequence::END);
    assert!(soon(&mut waiting).await.is_none());
    let mut fresh = journal.follow(Sequence::START);
    assert_eq!(soon(&mut fresh).await.expect("is there").expect("works").sequence, Sequence(1));
    ouroblob.delete_range("", "").await.expect("works");
    let is_told = |found: &Result<Vec<_>>| matches!(found, Err(Error::Restarted));
    for entries in [reading, waiting, fresh] {
        let found = compio::time::timeout(MINUTE, all(entries)).await.expect("it is told soon");
        assert!(is_told(&found), "{found:?}");
    }
    let mut again = journal.follow(Sequence::START);
    assert!(soon(&mut again).await.is_none());
    // Also if there are new ones, but not as many yet
    assert_eq!(append(journal, &["b"]).await, [1]);
    assert_eq!(soon(&mut again).await.expect("is there").expect("works").sequence, Sequence(1));
    assert!(is_told(&all(journal.read(Sequence(301))).await));
    assert!(is_told(&all(journal.follow(Sequence(301))).await));
    assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), numbered(&[(1, "b")]));
}

/// Otherwise nobody could tell that it is a second one.
#[compio_sim::test]
async fn test_trim_never_leaves_a_second_copy_without_its_first() {
    let Setup { keys, journal, scene: _scene, .. } = &start(KeyOrder::Natural).await;
    // The bundles overlap: 1 comes again as 3, 2 as 5, and 4 as 7
    for (record, copied) in [("a", 0), ("b", 1), ("c", 2), ("d", 4)] {
        append(journal, &[record]).await;
        if copied > 0 {
            sleep(MINUTE).await;
            again(keys, copied, 1).await;
        }
    }
    sleep(MINUTE * 11).await;
    assert_eq!(append(journal, &["e"]).await, [8]);
    let expected = numbered(&[(1, "a"), (2, "b"), (4, "c"), (6, "d"), (8, "e")]);
    // Between the copies of two of them, and then of all others. Nothing overlaps at 8
    for (before, first) in [(3, 1), (6, 1), (7, 1), (8, 8)] {
        journal.trim(Sequence(before)).await.expect("works");
        let expected: Vec<_> = expected.iter().filter(|(number, _)| *number >= first).cloned().collect();
        assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), expected, "before {before}");
    }

    // One that comes only after the trim finds its first one there
    journal.trim(Sequence::END).await.expect("works");
    append(journal, &["f"]).await;
    let unread = journal.read(Sequence(8));
    journal.trim(Sequence::END).await.expect("works");
    again(keys, 8, 1).await;
    assert_eq!(all(unread).await.expect("works"), numbered(&[(8, "e"), (9, "f")]));
    assert_eq!(all(journal.read(Sequence::START)).await.expect("works"), numbered(&[(8, "e"), (9, "f")]));
}
