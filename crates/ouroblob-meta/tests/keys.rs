//! `MemoryKeys` answers like `OxiaKeys`: both get the same random calls. If they differ, calls are
//! left out as long as they still do. `KEYS_SEEDS` and `KEYS_FIRST_SEED` choose the calls. It needs
//! Docker.

#![cfg(not(compio_sim))]

use std::collections::HashMap;
use std::collections::HashSet;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use compio::time::timeout;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::try_join_all;
use futures_util::stream::LocalBoxStream;
use ouroblob_meta::Deleted;
use ouroblob_meta::Error;
use ouroblob_meta::Expected;
use ouroblob_meta::KeyChange;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::Keys;
use ouroblob_meta::MemoryKeys;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::Nearest;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaOptions;
use oxia::OxiaClient;

/// How many programs there are, each with a session of its own.
const PROGRAMS: usize = 3;
/// How many keys tell that all changes before them have come: enough for one on each shard.
const MARKS: usize = 64;
const PATIENCE: Duration = Duration::from_secs(20);
const NEAREST: [Nearest; 5] =
    [Nearest::Equal, Nearest::AtOrBefore, Nearest::Before, Nearest::AtOrAfter, Nearest::After];
/// In both orders of keys, some are next to a slash, to each other, or to our own.
const KEYS: [&str; 18] = [
    "a",
    "a-",
    "a/",
    "a//",
    "a/b",
    "a/b/c",
    "a/c",
    "a0",
    "b",
    "é",
    "\u{10ffff}",
    "__ouroblob",
    "__ouroblob/",
    "__ouroblob/x",
    "__ouroblob0",
    "~/a",
    // These look as if they had numbers
    "n-0",
    "n-",
];
const PARTITIONS: [&str; 3] = ["p", "q", "r"];
const INDEXES: [&str; 2] = ["color", "size"];

/// Something that a program does. An expected version is the number of the value that it is of.
#[derive(Clone, Debug)]
enum Call {
    Put(KeyPut),
    Get(String, Nearest, KeyPlace),
    Delete(String, Expected, Option<String>),
    DeleteRange(String, String, Option<String>),
    List(String, String, KeyPlace),
    Scan(String, String, KeyPlace),
    /// Ends the session of the program, and starts the next one.
    EndSession,
    /// Returns what somebody has heard who watches, since the last time.
    Changes,
}

/// What a store says. Versions are those of values, or -1.
#[derive(Clone, Debug, PartialEq)]
enum Answer {
    /// The key, how often it was written, and whether it is of a session.
    Put(Option<(String, i64, bool)>),
    Records(Vec<Found>),
    Keys(Vec<String>),
    Deleted(Deleted),
    Done,
    Changes(Vec<KeyChange>),
    /// The store doesn't take this.
    Refused,
    /// It should never fail otherwise.
    Failed(String),
}

#[derive(Clone, Debug, PartialEq)]
struct Found {
    key: String,
    value: String,
    is_version_of_value: bool,
    modifications: i64,
    identity: Option<String>,
    has_session: bool,
    index_key: Option<String>,
}

/// Makes the keys of an empty namespace.
trait Namespace {
    type Keys: Keys;
    async fn empty(&self);
    async fn connect(&self, identity: String) -> Self::Keys;
}

struct Oxia(&'static str);

impl Oxia {
    fn options(&self) -> OxiaOptions {
        OxiaOptions {
            address: self.0.to_owned(),
            namespace: "default".to_owned(),
            session_timeout: Duration::from_secs(30),
            token: None,
            tls: None,
        }
    }
}

struct Memory(KeyOrder, std::cell::RefCell<MemoryNamespace>);

impl Namespace for Oxia {
    type Keys = OxiaKeys;

    async fn empty(&self) {
        let client = OxiaClient::builder().service_address(self.0).build().await.expect("connects");
        client.delete_range("", "").await.expect("deletes all");
        assert_eq!(client.list("", "").await.expect("lists"), Vec::<String>::new());
        client.close().await.expect("closes");
    }

    async fn connect(&self, identity: String) -> OxiaKeys {
        OxiaKeys::connect(self.options(), Some(identity)).await.expect("connects")
    }
}

impl Namespace for Memory {
    type Keys = MemoryKeys;

    async fn empty(&self) {
        self.1.replace(MemoryNamespace::new(self.0));
    }

    async fn connect(&self, identity: String) -> MemoryKeys {
        let keys = self.1.borrow().connect(&identity);
        // The other one leaves this there
        let probe =
            KeyPut { key: "__ouroblob/order".into(), expected: Expected::Absent, ..KeyPut::default() };
        keys.put(probe).await.expect("puts");
        keys
    }
}

fn random_calls(random: &mut fastrand::Rng, count: usize) -> Vec<(usize, Call)> {
    // Each key is only written with one partition, or without any: with two it would be two
    // records, and whoever asks for it without a partition gets that of the shard that answers
    // first
    let random_partition = |random: &mut fastrand::Rng| {
        (random.u32(..3) == 0).then(|| PARTITIONS[random.usize(..PARTITIONS.len())].to_owned())
    };
    let homes = KEYS.map(|key| (key, random_partition(random)));
    let homes = HashMap::from(homes);
    // The version of another key means nothing: shards count for themselves, so it can be the same
    let mut written = HashMap::<_, Vec<i64>>::new();
    // With the last one, none gets numbers any more
    let count_of_keys = KEYS.len() - [0, 1, 2, 2][random.usize(..4)];
    let mut calls = Vec::new();
    for value in 0..count as i64 {
        let mut pick = |all: &[&'static str]| all[random.usize(..all.len())];
        let keys = &KEYS[..count_of_keys];
        let (key, other) = (pick(keys), pick(keys));
        let (index, index_keys) = (pick(&INDEXES).to_owned(), [pick(keys), pick(keys)]);
        let home = homes[key].clone();
        let partition = if random.u32(..5) == 0 { random_partition(random) } else { home.clone() };
        let known = written.entry(key).or_default();
        let expected = match random.u32(..6) {
            0 | 1 if !known.is_empty() => Expected::Version(known[random.usize(..known.len())]),
            2 => Expected::Absent,
            _ => Expected::Any,
        };
        let place = KeyPlace { partition: partition.clone(), index: (random.u32(..3) == 0).then_some(index) };
        let start = if random.u32(..8) == 0 { String::new() } else { key.to_owned() };
        let end = if random.u32(..8) == 0 { String::new() } else { other.to_owned() };
        let key = key.to_owned();
        let call = match random.u32(..40) {
            0..17 => {
                let indexes = INDEXES.iter().zip(index_keys).filter(|_| random.u32(..3) == 0);
                let mut put = KeyPut {
                    key,
                    value: value.to_string().into(),
                    expected,
                    partition: home,
                    steps: Vec::new(),
                    indexes: indexes.map(|(name, key)| ((*name).to_owned(), key.to_owned())).collect(),
                    is_ephemeral: random.u32(..5) == 0,
                };
                if random.u32(..5) == 0 {
                    let (key, partition) = [("n", "p"), ("n/m", "q")][random.usize(..2)];
                    put.key = key.to_owned();
                    put.expected = if random.u32(..20) == 0 { Expected::Absent } else { Expected::Any };
                    put.partition = Some(partition.to_owned());
                    // Now and then the first one is 0, which isn't allowed
                    let first = random.u64(..20).min(3);
                    put.steps = [first, random.u64(..3), random.u64(..3)][..random.usize(1..=3)].to_vec();
                } else {
                    known.push(value);
                }
                Call::Put(put)
            }
            17..25 => Call::Get(key, NEAREST[random.usize(..NEAREST.len())], place),
            25..29 => Call::Delete(key, expected, partition),
            29 => Call::DeleteRange(start, end, partition),
            30..33 => Call::List(start, end, place),
            33..36 => Call::Scan(start, end, place),
            36 => Call::EndSession,
            _ => Call::Changes,
        };
        calls.push((random.usize(..PROGRAMS), call));
    }
    calls
}

/// Returns what an empty namespace says to these calls.
async fn answers<N: Namespace>(namespace: &N, calls: &[(usize, Call)]) -> Vec<Answer> {
    namespace.empty().await;
    let mut programs = Vec::new();
    for number in 0..PROGRAMS {
        programs.push(namespace.connect(format!("program {number}")).await);
    }
    // It has a client of its own, which stays when the sessions end
    let watcher = namespace.connect("watcher".into()).await;
    let mut changes = watcher.changes().await.expect("watches");
    let (mut versions, mut answers) = (HashMap::new(), Vec::new());
    for (number, (program, call)) in calls.iter().enumerate() {
        let answer = match call {
            Call::EndSession => {
                let ended = programs[*program].close().await;
                programs[*program] = namespace.connect(format!("program {program}")).await;
                ended.map(|()| Answer::Done)
            }
            Call::Changes => hear(&watcher, &mut changes, number, &versions).await,
            call => answer(&programs[*program], call, &mut versions).await,
        };
        answers.push(answer.unwrap_or_else(|error| match error {
            Error::Store(_) | Error::Refused(_) => Answer::Refused,
            error => Answer::Failed(format!("{error:?}")),
        }));
    }
    for keys in programs.iter().chain([&watcher]) {
        keys.close().await.expect("closes");
    }
    answers
}

async fn answer(keys: &impl Keys, call: &Call, versions: &mut HashMap<i64, i64>) -> Result<Answer, Error> {
    let known = |expected: &Expected, versions: &HashMap<i64, i64>| match expected {
        // The call that wrote it can be left out, or it has written nothing
        Expected::Version(value) => Expected::Version(versions.get(value).copied().unwrap_or(1 << 40)),
        other => *other,
    };
    let found = |record: KeyRecord| {
        let value = String::from_utf8(record.value.to_vec()).expect("it is text");
        let version = value.parse().ok().and_then(|value: i64| versions.get(&value));
        Found {
            key: record.key,
            is_version_of_value: version == Some(&record.version.id),
            value,
            modifications: record.version.modifications,
            has_session: record.version.session.is_some(),
            identity: record.version.identity,
            index_key: record.index_key,
        }
    };
    Ok(match call {
        Call::Put(put) => {
            let value = std::str::from_utf8(&put.value).expect("it is text").parse().expect("a number");
            let put = KeyPut { expected: known(&put.expected, versions), ..put.clone() };
            let put = keys.put(put).await?;
            if let Some((_, version)) = &put {
                versions.insert(value, version.id);
            }
            Answer::Put(put.map(|(key, version)| (key, version.modifications, version.session.is_some())))
        }
        Call::Get(key, nearest, place) => {
            Answer::Records(keys.get(key, *nearest, place).await?.into_iter().map(found).collect())
        }
        Call::Delete(key, expected, partition) => {
            Answer::Deleted(keys.delete(key, known(expected, versions), partition.as_deref()).await?)
        }
        Call::DeleteRange(start, end, partition) => {
            keys.delete_range(start, end, partition.as_deref()).await?;
            Answer::Done
        }
        Call::List(start, end, place) => {
            Answer::Keys(keys.list(start, end, place).await?.try_collect().await?)
        }
        Call::Scan(start, end, place) => {
            Answer::Records(keys.scan(start, end, place).await?.map_ok(found).try_collect().await?)
        }
        Call::EndSession | Call::Changes => unreachable!("it is no call of one client"),
    })
}

/// Returns the changes that have come since the last time.
async fn hear(
    keys: &impl Keys,
    changes: &mut LocalBoxStream<'static, KeyChange>,
    number: usize,
    versions: &HashMap<i64, i64>,
) -> Result<Answer, Error> {
    let marks: Vec<_> = (0..MARKS).map(|mark| format!("mark {number} {mark}")).collect();
    try_join_all(marks.iter().map(|key| keys.put(KeyPut { key: key.clone(), ..KeyPut::default() }))).await?;
    let mut left: HashSet<_> = marks.iter().cloned().collect();
    let mut heard = Vec::new();
    while !left.is_empty() {
        let Ok(Some(change)) = timeout(PATIENCE, changes.next()).await else {
            return Ok(Answer::Failed(format!("no more changes after {heard:?}")));
        };
        match change {
            KeyChange::Put { key, .. } | KeyChange::Delete { key } if key.starts_with("mark ") => {
                left.remove(&key);
            }
            KeyChange::Put { key, version } => {
                let is_known = versions.values().any(|known| *known == version);
                heard.push(KeyChange::Put { key, version: if is_known { 0 } else { -1 } });
            }
            change => heard.push(change),
        }
    }
    try_join_all(marks.iter().map(|key| keys.delete(key, Expected::Any, None))).await?;
    // Those of several keys have no order, and each shard tells of a range
    let sorted_by = |change: &KeyChange| match change {
        KeyChange::Put { key, .. } | KeyChange::Delete { key } => (0, key.clone(), None),
        KeyChange::DeleteRange { start, end } => (1, start.clone(), end.clone()),
        KeyChange::Missed => (2, String::new(), None),
    };
    heard.sort_by_key(sorted_by);
    heard.dedup_by(|a, b| a == b && matches!(a, KeyChange::DeleteRange { .. }));
    Ok(Answer::Changes(heard))
}

/// Returns the calls up to the first one that isn't answered the same, with both answers to each.
async fn difference(
    oxia: &impl Namespace,
    memory: &impl Namespace,
    calls: &[(usize, Call)],
) -> Option<Vec<(usize, Call, Answer, Answer)>> {
    let (one, other) = (answers(oxia, calls).await, answers(memory, calls).await);
    let mut steps = Vec::new();
    for ((program, call), (one, other)) in calls.iter().zip(one.into_iter().zip(other)) {
        let is_same = one == other && !matches!(one, Answer::Failed(_));
        steps.push((*program, call.clone(), one, other));
        if !is_same {
            return Some(steps);
        }
    }
    None
}

async fn check(address: &'static str, order: KeyOrder) {
    let env = |name: &str, or: u64| std::env::var(name).map_or(or, |it| it.parse().expect("a number"));
    let oxia = Oxia(address);
    let keys = oxia.connect("order".into()).await;
    assert_eq!(keys.order(), order);
    keys.close().await.expect("closes");
    let memory = Memory(order, MemoryNamespace::new(order).into());
    assert_eq!(sequence(&memory).await, sequence(&oxia).await, "memory and Oxia, {order:?}");
    let first = env("KEYS_FIRST_SEED", 0);
    for seed in first..first + env("KEYS_SEEDS", 3) {
        let calls = random_calls(&mut fastrand::Rng::with_seed(seed), 300);
        let Some(mut steps) = difference(&oxia, &memory, &calls).await else { continue };
        let mut size = steps.len();
        while size > 0 {
            let mut at = 0;
            while at < steps.len() {
                let mut fewer: Vec<_> =
                    steps.iter().map(|(program, call, ..)| (*program, call.clone())).collect();
                fewer.drain(at..fewer.len().min(at + size));
                match difference(&oxia, &memory, &fewer).await {
                    Some(found) => steps = found,
                    None => at += size,
                }
            }
            size /= 2;
        }
        let steps = steps.iter().map(|(program, call, oxia, memory)| {
            let answers = if oxia == memory {
                format!("both: {oxia:?}")
            } else {
                format!("Oxia:   {oxia:?}\n    memory: {memory:?}")
            };
            format!("  program {program}: {call:?}\n    {answers}\n")
        });
        panic!("seed {seed}, {order:?}:\n{}", steps.collect::<String>());
    }
}

#[compio::test]
async fn test_memory_is_like_oxia() {
    check(ouroblob_test_oxia::address(), KeyOrder::Hierarchical).await;
}

#[compio::test]
async fn test_memory_is_like_oxia_with_natural_order() {
    check(ouroblob_test_oxia::natural_address(), KeyOrder::Natural).await;
}

/// What somebody hears about a sequence: the last key at each point, after some calls.
async fn sequence<N: Namespace>(namespace: &N) -> Vec<Option<String>> {
    namespace.empty().await;
    let keys = namespace.connect("it".into()).await;
    let put = async |key: &str, partition: &str, steps: &[u64]| {
        let (partition, steps) = (Some(partition.to_owned()), steps.to_vec());
        let put = KeyPut { key: key.to_owned(), partition, steps, ..KeyPut::default() };
        keys.put(put).await.expect("puts").expect("without a condition").0
    };
    let mut last = Vec::new();
    // It is the last one that comes before nothing more does for a while
    let hear = async |updates: &mut LocalBoxStream<'static, String>| {
        let mut last = None;
        while let Ok(Some(update)) = timeout(Duration::from_millis(500), updates.next()).await {
            last = Some(update);
        }
        last
    };
    let mut empty = keys.sequence("n", "p").await.expect("follows");
    last.push(hear(&mut empty).await);
    put("n", "p", &[1]).await;
    let second = put("n", "p", &[1, 5]).await;
    last.push(hear(&mut empty).await);
    // Whoever comes later
    let mut later = keys.sequence("n", "p").await.expect("follows");
    last.push(hear(&mut later).await);
    // Others
    put("n/m", "p", &[1]).await;
    put("nn", "p", &[1]).await;
    put("n-x", "p", &[]).await;
    last.push(hear(&mut later).await);
    keys.delete(&second, Expected::Any, Some("p")).await.expect("deletes");
    last.push(hear(&mut later).await);
    put("n", "p", &[7]).await;
    last.push(hear(&mut later).await);
    keys.close().await.expect("closes");
    last
}

/// Passes all connections on to a server, unless they are cut.
struct Line {
    address: String,
    is_cut: Arc<AtomicBool>,
    open: Arc<Mutex<Vec<TcpStream>>>,
}

impl Line {
    fn to(server: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let address = listener.local_addr().expect("it is bound").to_string();
        let (is_cut, open) = (Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(Vec::new())));
        let line = Self { address, is_cut: is_cut.clone(), open: open.clone() };
        std::thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
                let mut open = open.lock().expect("nobody panics with it");
                if is_cut.load(SeqCst) {
                    continue;
                }
                let server = TcpStream::connect(server).expect("the server runs");
                for (from, to) in [(&client, &server), (&server, &client)] {
                    let mut from = from.try_clone().expect("a copy");
                    let mut to = to.try_clone().expect("a copy");
                    std::thread::spawn(move || {
                        let _ = std::io::copy(&mut from, &mut to);
                        let _ = to.shutdown(Shutdown::Both);
                    });
                }
                open.extend([client, server]);
            }
        });
        line
    }

    fn cut(&self) {
        let mut open = self.open.lock().expect("nobody panics with it");
        self.is_cut.store(true, SeqCst);
        for connection in open.drain(..) {
            let _ = connection.shutdown(Shutdown::Both);
        }
    }
}

/// Who was away for too long hears that changes are missing, and then all new ones.
#[compio::test]
async fn test_changes_that_oxia_has_forgotten_are_missed() {
    let server = ouroblob_test_oxia::forgetful_address();
    let line = Line::to(server);
    let writer = Oxia(server).connect("writer".into()).await;
    let options = OxiaOptions { address: line.address.clone(), ..Oxia(server).options() };
    let watcher = OxiaKeys::connect(options, None).await.expect("connects");
    let mut changes = watcher.changes().await.expect("watches");
    let put = async |key: String| {
        writer.put(KeyPut { key, ..KeyPut::default() }).await.expect("puts").expect("no condition");
    };
    let mut wait_for = async |wanted: &str| {
        let mut before = Vec::new();
        loop {
            match timeout(PATIENCE, changes.next()).await.expect("it comes").expect("it goes on") {
                KeyChange::Put { key, .. } if key == wanted => return before,
                change => before.push(change),
            }
        }
    };
    put("before".into()).await;
    wait_for("before").await;
    line.cut();
    // On each shard
    for number in 0..MARKS {
        put(format!("lost {number}")).await;
    }
    compio::time::sleep(Duration::from_secs(4)).await;
    line.is_cut.store(false, SeqCst);
    // Each shard is back by itself, so what comes after is only sure with a pause
    compio::time::sleep(Duration::from_secs(5)).await;
    put("after".into()).await;
    let missed = wait_for("after").await;
    assert_eq!(missed, vec![KeyChange::Missed; 4], "one for each shard, and none of those that are lost");
}
