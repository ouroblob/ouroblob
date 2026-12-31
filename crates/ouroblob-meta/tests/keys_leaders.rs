//! What a writer hears while the leaders of a real Oxia change. Each key has only one writer, so if
//! something isn't there as it should be, that was an earlier copy of its own change, which the client
//! of Oxia has sent twice. `just leaders-consistency` runs it. It needs Docker.
#![cfg(not(compio_sim))]

mod line;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::future::join_all;
use futures_util::future::select;
use ouroblob_meta::Deleted;
use ouroblob_meta::Expected;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaOptions;
use ouroblob_test_oxia::OxiaCluster;

use crate::line::Line;

const WRITERS: usize = 200;
const PATIENCE: Duration = Duration::from_secs(120);
/// The client of Oxia says that it sends nothing again before that.
const SOON: Duration = Duration::from_millis(100);

/// How often each thing was heard, how often soon, and the shortest and the longest time.
#[derive(Default)]
struct Heard(RefCell<BTreeMap<String, (usize, usize, Duration, Duration)>>);

impl Heard {
    fn note(&self, what: &str, took: Duration) {
        let mut all = self.0.borrow_mut();
        let (count, soon, first, last) =
            all.entry(what.to_owned()).or_insert((0, 0, Duration::MAX, Duration::ZERO));
        *count += 1;
        *soon += usize::from(took < SOON);
        *first = took.min(*first);
        *last = took.max(*last);
    }
}

async fn get(keys: &OxiaKeys, key: &str) -> Option<KeyRecord> {
    let end = Instant::now() + PATIENCE;
    loop {
        match keys.get(key, Nearest::Equal, &KeyPlace::default()).await {
            Ok(found) => return found,
            Err(error) => assert!(Instant::now() < end, "{error}"),
        }
        sleep(Duration::from_millis(50)).await;
    }
}

/// Writes and deletes one key again and again, and compares what it hears with what is there.
async fn write(keys: &OxiaKeys, key: String, end: Instant, heard: &Heard) {
    let mut there: Option<KeyRecord> = None;
    // Those that had no answer, and weren't there. They can still come
    let mut lost = BTreeSet::new();
    let mut number = 0_u64;
    while Instant::now() < end {
        number += 1;
        let asked = Instant::now();
        // Whether it was done, by its answer. An error says nothing, or that nothing was done
        let (what, is_done) = if there.is_some() && number.is_multiple_of(3) {
            match keys.delete(&key, Expected::Any, None).await {
                Ok(Deleted::Done) => ("delete: done", Some(true)),
                Ok(_) => ("delete: nothing there", Some(false)),
                Err(error) if error.has_changed_nothing() => ("delete: refused", Some(false)),
                Err(_) => ("delete: no answer", None),
            }
        } else {
            let expected =
                there.as_ref().map_or(Expected::Absent, |there| Expected::Version(there.version.id));
            let value = number.to_string().into();
            match keys.put(KeyPut { key: key.clone(), value, expected, ..KeyPut::default() }).await {
                Ok(Some(_)) => ("put: done", Some(true)),
                Ok(None) => ("put: not as expected", Some(false)),
                Err(error) if error.has_changed_nothing() => ("put: refused", Some(false)),
                Err(_) => ("put: no answer", None),
            }
        };
        let took = asked.elapsed();
        let found = get(keys, &key).await;
        let is_same =
            found.as_ref().map(|found| &found.version) == there.as_ref().map(|there| &there.version);
        let value = found.as_ref().map(|found| {
            std::str::from_utf8(&found.value).expect("it is text").parse::<u64>().expect("it is a number")
        });
        let is_ours = if what.starts_with("delete") { value.is_none() } else { value == Some(number) };
        // One without an answer from before can be there now, or have deleted what was there
        let is_late = !is_ours && !is_same && (value.is_none_or(|value| lost.contains(&value)));
        let is_there = match (is_ours, is_same, is_late) {
            (true, ..) => "it was done",
            (_, true, _) => "it was not done",
            (.., true) => "an earlier one was done late",
            _ => panic!("{key}: {what} for number {number}, but there is {found:?} instead of {there:?}"),
        };
        assert!(
            is_done != Some(true) || is_ours || is_late,
            "{key}: {what} for {number}, but {found:?} is there"
        );
        heard.note(&format!("{what}, and {is_there}"), took);
        if is_done != Some(true) && !is_ours {
            lost.insert(number);
        }
        there = found;
    }
}

/// Lets all write for some time, or as long as the environment says, and prints what they heard.
async fn run(address: &str, namespace: &str, disturb: impl Future<Output = Infallible>) {
    let seconds =
        std::env::var("OUROBLOB_CONSISTENCY_SECONDS").map_or(60, |it| it.parse().expect("a number"));
    let started = Instant::now();
    let keys = loop {
        let options = OxiaOptions { namespace: namespace.to_owned(), ..OxiaOptions::new(address) };
        match OxiaKeys::connect(options, None).await {
            Ok(keys) => break keys,
            Err(error) => assert!(started.elapsed() < PATIENCE, "{error}"),
        }
        sleep(Duration::from_millis(200)).await;
    };
    let (heard, end) = (Heard::default(), Instant::now() + Duration::from_secs(seconds));
    let writers = join_all((0..WRITERS).map(|index| write(&keys, format!("key {index}"), end, &heard)));
    select(pin!(writers), pin!(disturb)).await;
    eprintln!("how often, how often within {SOON:?}, the shortest and the longest time:");
    for (what, (count, soon, first, last)) in &*heard.0.borrow() {
        eprintln!("{count:>8} {soon:>8} {first:>10.3?} {last:>10.3?}  {what}");
    }
}

/// The server has the writes, and only their answers are lost.
#[compio::test]
#[ignore = "it takes as long as one wants: `just leaders-consistency`"]
async fn test_what_writers_hear_while_connections_are_cut() {
    let line = Line::to(ouroblob_test_oxia::address());
    let disturb = async {
        loop {
            sleep(Duration::from_millis(fastrand::u64(..2000))).await;
            line.cut();
            if fastrand::bool() {
                sleep(Duration::from_millis(fastrand::u64(..1000))).await;
            }
            line.mend();
        }
    };
    run(&line.address, "default", disturb).await;
}

#[compio::test]
#[ignore = "it takes as long as one wants: `just leaders-consistency`"]
async fn test_what_writers_hear_while_leaders_change() {
    let oxia = OxiaCluster::start();
    let disturb = async {
        loop {
            sleep(Duration::from_millis(1000 + fastrand::u64(..8000))).await;
            let server = fastrand::usize(..oxia.addresses().len());
            match fastrand::u8(..4) {
                0 | 1 => oxia.signal(server, "KILL"),
                2 => oxia.signal(server, "TERM"),
                _ => {
                    oxia.signal(server, "STOP");
                    sleep(Duration::from_millis(fastrand::u64(..8000))).await;
                    oxia.signal(server, "CONT");
                }
            }
        }
    };
    run(&oxia.addresses()[0], "users", disturb).await;
    // Each of the three shards has got one at the start
    let elections = oxia.elections();
    eprintln!("{elections} times, a shard got a leader");
    assert!(elections > 3, "no leader has changed, so this has shown nothing");
}
