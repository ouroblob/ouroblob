//! Programs that use the crate `ouroblob`: processes of their own, each with its session and what it
//! remembers. They share a few keys and a journal, while nodes, programs and Oxia are killed. All
//! that they were told must be true. `just values-consistency` runs it for as long as one wants.
//!
//! A program is this test, started again as `program_of_the_test`. It writes down what it is about to
//! change, and what it was told, so it can be killed at any time.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::io::BufRead;
use std::io::BufReader;
use std::pin::pin;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio::time::timeout;
use futures_util::StreamExt;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use ouroblob::Error;
use ouroblob::Event;
use ouroblob::GetResult;
use ouroblob::Ouroblob;
use ouroblob::Sequence;
use ouroblob::Version;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_shelf::Directory;
use ouroblob_shelf::FileSystem;
use ouroblob_test_history::Heard;
use ouroblob_test_history::JournalAnswer;
use ouroblob_test_history::JournalCall;
use ouroblob_test_history::JournalEvent;
use ouroblob_test_history::KeyAnswer;
use ouroblob_test_history::KeyCondition;
use ouroblob_test_history::KeyEvent;
use ouroblob_test_history::KeyRequest;
use ouroblob_test_history::Last;
use ouroblob_test_history::Watched;
use ouroblob_test_history::Written;
use ouroblob_test_history::check_journal;
use ouroblob_test_history::check_keys_sent_twice;
use ouroblob_test_history::check_watch;
use ouroblob_test_oxia::OxiaCluster;
use ouroblob_test_oxia::UsersServer;
use rustix::process::Pid;
use rustix::process::Signal;
use rustix::process::kill_process;
use rustix::time::ClockId;
use rustix::time::clock_gettime;
use serde::Deserialize;
use serde::Serialize;

use crate::NODES;
use crate::Restarted;
use crate::number;
use crate::start_node;
use crate::until;

/// How many programs there are at the same time, and how many tasks each has.
const PROGRAMS: u64 = 4;
const TASKS: u64 = 4;
/// How many calls a task does.
const CALLS: u64 = 40;
/// How long a program may still find what others have replaced, while it is cut off from Oxia.
const STALENESS: Duration = Duration::from_secs(11);
/// How long everything may take to work again.
const PATIENCE: Duration = Duration::from_secs(120);
/// How long a program may take to connect, while Oxia is killed or stopped again and again. Each try
/// takes up to 30 seconds.
const CONNECTS: Duration = Duration::from_secs(600);
const KEYS: [&str; 4] = ["a", "b", "c/d", "e"];
/// This one has a partition.
const PARTITION: (&str, &str) = ("e", "p");
/// What the lines of a program begin with.
const LINE: &str = "@told ";

/// Something that has happened to a key or to the journal.
#[derive(Clone, Debug, Serialize, Deserialize)]
enum Told {
    Key(KeyEvent),
    Journal(JournalEvent),
}

/// What a program writes.
#[derive(Debug, Serialize, Deserialize)]
enum Line {
    /// It is about to do this, whose number comes with the answer. If there is none, nobody knows.
    Begins(u64, Vec<Told>),
    /// It was told this.
    Ends(u64, Vec<Told>),
}

/// Returns the time by a clock that all processes share.
fn now() -> Duration {
    let now = clock_gettime(ClockId::Monotonic);
    Duration::new(now.tv_sec as u64, now.tv_nsec as u32)
}

/// Returns what a value has: often little, and now and then two chunks.
fn content(value: u64) -> Vec<u8> {
    let size = if value.is_multiple_of(50) { 9 << 20 } else { value * 7919 % 100_000 };
    (0..size).map(|at| (value.wrapping_mul(31) + at / 7) as u8).collect()
}

fn written(version: &Version) -> Written {
    Written { id: version.id, modifications: version.modifications }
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

/// Reads a value, and returns what its reader was told. An update has a number of its own, and the
/// data of another one.
async fn read(found: GetResult) -> KeyAnswer {
    let number = |name: &str| found.record.attributes[name].parse::<u64>().expect("it is a number");
    let (value, data, version) = (number("value"), number("data"), written(&found.record.version));
    match found.value.bytes().await {
        Ok(bytes) if bytes == content(data) => KeyAnswer::Found(Some((value, version))),
        Ok(bytes) => KeyAnswer::Damaged(format!("{} bytes that aren't those of {data}", bytes.len())),
        Err(_) => KeyAnswer::Unknown,
    }
}

/// Calls something that can have a partition with that of the key.
macro_rules! at {
    ($builder:expr, $key:expr) => {{
        let builder = $builder;
        if $key.ends_with(PARTITION.0) { builder.partition(PARTITION.1) } else { builder }
    }};
}

async fn connect(address: &str, identity: &str, patience: Duration) -> Ouroblob {
    let started = Instant::now();
    loop {
        let builder = Ouroblob::builder().cluster("default").namespace("users").identity(identity);
        match builder.connect(address).await {
            Ok(ouroblob) => return ouroblob,
            Err(error) => assert!(started.elapsed() < patience, "it can't connect: {error}"),
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// Closes a client. If Oxia is away, its session ends by itself later, and it says so.
async fn close(ouroblob: &Ouroblob) {
    let closed = ouroblob.close().await;
    assert!(matches!(closed, Ok(()) | Err(Error::Unknown(_))), "{closed:?}");
}

/// A client, and what it notes.
struct User<'a> {
    ouroblob: Ouroblob,
    /// Its number, which no other process ever has.
    client: usize,
    prefix: String,
    /// The numbers of its values begin here.
    values: Cell<u64>,
    calls: Cell<u64>,
    known: RefCell<HashMap<String, i64>>,
    has_doubt: Cell<bool>,
    below: &'a dyn Fn(u64) -> u64,
    write: &'a dyn Fn(Line),
}

impl User<'_> {
    fn key_event(&self, key: &str, start: Duration, request: KeyRequest, answer: KeyAnswer) -> Told {
        if let KeyAnswer::Put(written) | KeyAnswer::Found(Some((_, written))) = answer {
            self.known.borrow_mut().insert(key.to_owned(), written.id);
        }
        Told::Key(KeyEvent { key: key.to_owned(), client: self.client, start, end: now(), request, answer })
    }

    fn journal_event(&self, start: Duration, call: JournalCall, answer: JournalAnswer) -> Told {
        Told::Journal(JournalEvent { client: self.client, start, end: now(), call, answer })
    }

    /// Notes something before it is done, and returns its number.
    fn begin(&self, told: Vec<Told>) -> u64 {
        self.calls.set(self.calls.get() + 1);
        (self.write)(Line::Begins(self.calls.get(), told));
        self.calls.get()
    }

    fn end(&self, call: u64, told: Vec<Told>) {
        (self.write)(Line::Ends(call, told));
    }

    /// Changes a key, and notes that before and after it. `is_passing` says whether the value may go
    /// away with a session, which the call can still find out.
    async fn change(
        &self,
        key: &str,
        request: KeyRequest,
        is_passing: &Cell<bool>,
        call: impl Future<Output = Result<KeyAnswer, Error>>,
    ) {
        let start = now();
        let more = || match request {
            KeyRequest::Put(value, _) if is_passing.get() => {
                Some(self.key_event(key, start, KeyRequest::EndSession(value), KeyAnswer::Unknown))
            }
            _ => None,
        };
        let begins = self.key_event(key, start, request.clone(), KeyAnswer::Unknown);
        let number = self.begin([begins].into_iter().chain(more()).collect());
        let answer = call.await.unwrap_or_else(failed);
        let ends = self.key_event(key, start, request.clone(), answer);
        self.end(number, [ends].into_iter().chain(more()).collect());
    }

    async fn put(&self, key: &str) {
        self.values.set(self.values.get() + 1);
        let value = self.values.get();
        let known = self.known.borrow().get(key).copied();
        let put = at!(self.ouroblob.put(key, content(value)), key).attribute("value", value.to_string());
        let mut put = put.attribute("data", value.to_string());
        let is_passing = Cell::new((self.below)(8) == 0);
        if is_passing.get() {
            put = put.ephemeral();
        }
        let done = |done: Result<ouroblob::PutResult, Error>| Ok(KeyAnswer::Put(written(&done?.version)));
        match ((self.below)(4), known) {
            (0, _) => {
                let request = KeyRequest::Put(value, KeyCondition::Absent);
                self.change(key, request, &is_passing, async { done(put.if_absent().await) }).await;
            }
            (1 | 2, Some(id)) => {
                let request = KeyRequest::Put(value, KeyCondition::Version(id));
                self.change(key, request, &is_passing, async { done(put.if_version(id).await) }).await;
            }
            _ => {
                let request = KeyRequest::Put(value, KeyCondition::None);
                self.change(key, request, &is_passing, async { done(put.await) }).await;
            }
        }
    }

    async fn update(&self, key: &str) {
        self.values.set(self.values.get() + 1);
        let value = self.values.get();
        let update = at!(self.ouroblob.update(key), key).attribute("value", value.to_string());
        let request = KeyRequest::Put(value, KeyCondition::None);
        // It is as long there as what was there before, which only the answer tells
        let is_passing = Cell::new(true);
        let update = async {
            let version = update.await?.version;
            is_passing.set(version.session.is_some());
            Ok(KeyAnswer::Put(written(&version)))
        };
        self.change(key, request, &is_passing, update).await;
    }

    async fn delete(&self, key: &str) {
        let id = self.known.borrow().get(key).copied().filter(|_| (self.below)(2) == 0);
        let delete = at!(self.ouroblob.delete(key), key);
        let delete = if let Some(id) = id { delete.if_version(id) } else { delete };
        let delete = async { delete.await.map(|()| KeyAnswer::Deleted) };
        self.change(key, KeyRequest::Delete(id), &Cell::new(false), delete).await;
    }

    async fn delete_range(&self) {
        let (from, to) = (format!("{}a", self.prefix), format!("{}c", self.prefix));
        let start = now();
        let told = |answer: KeyAnswer| {
            KEYS[..2].iter().map(move |key| {
                self.key_event(
                    &format!("{}{key}", self.prefix),
                    start,
                    KeyRequest::DeleteRange,
                    answer.clone(),
                )
            })
        };
        let number = self.begin(told(KeyAnswer::Unknown).collect());
        let deleted = self.ouroblob.delete_range(from, to).await;
        let answer = if deleted.is_ok() { KeyAnswer::Deleted } else { KeyAnswer::Unknown };
        self.end(number, told(answer).collect());
    }

    /// Returns whether it was answered.
    async fn get(&self, key: &str, is_fresh: bool) -> bool {
        let start = now();
        let get = at!(self.ouroblob.get(key), key);
        let (request, get) =
            if is_fresh { (KeyRequest::GetFresh, get.fresh()) } else { (KeyRequest::Get, get) };
        let answer = match get.await {
            Ok(Some(found)) => read(found).await,
            Ok(None) => KeyAnswer::Found(None),
            Err(error) => failed(error),
        };
        let is_answered = matches!(answer, KeyAnswer::Found(_) | KeyAnswer::Damaged(_));
        self.end(0, vec![self.key_event(key, start, request, answer)]);
        is_answered
    }

    async fn append(&self) {
        // The next one would wait for some minutes until this one is there, or never comes
        if self.has_doubt.get() {
            return;
        }
        let journal = self.ouroblob.journal(format!("{}log", self.prefix));
        join_all((0..=(self.below)(3)).map(|_| {
            self.values.set(self.values.get() + 1);
            let (record, start) = (self.values.get(), now());
            let call = JournalCall::Append(record);
            let number = self.begin(vec![self.journal_event(start, call.clone(), JournalAnswer::Unknown)]);
            let append = journal.append(record.to_string());
            async move {
                let answer = match append.await {
                    Ok(Sequence(number)) => JournalAnswer::Appended(number),
                    Err(Error::Unavailable(_)) => JournalAnswer::NothingDone,
                    Err(Error::Unknown(_)) => {
                        self.has_doubt.set(true);
                        JournalAnswer::Unknown
                    }
                    Err(error) => panic!("nobody has asked for this: {error}"),
                };
                self.end(number, vec![self.journal_event(start, call, answer)]);
            }
        }))
        .await;
    }

    /// Reads the journal to its end, or follows it for a while. Returns whether nothing has failed.
    async fn read_journal(&self, follow: Option<Duration>) -> bool {
        let journal = self.ouroblob.journal(format!("{}log", self.prefix));
        let (start, mut found, mut failure) = (now(), Vec::new(), None);
        let (call, mut entries) = match follow {
            Some(_) => (JournalCall::Follow(0), journal.follow(Sequence::START)),
            None => (JournalCall::Read(0), journal.read(Sequence::START)),
        };
        let read = async {
            while let Some(entry) = entries.next().await {
                match entry {
                    Ok(entry) => {
                        let record = std::str::from_utf8(&entry.value).expect("it is text");
                        found.push((entry.sequence.0, record.parse().expect("it is a number")));
                    }
                    Err(error) => failure = Some(error),
                }
            }
        };
        match follow {
            Some(time) => _ = timeout(time, read).await,
            None => read.await,
        }
        let is_right = failure.is_none();
        let answer = match failure {
            None => JournalAnswer::Entries(found),
            Some(Error::Unavailable(_)) => JournalAnswer::Broken(found),
            Some(error) => panic!("reading has failed after {:?}: {error}", found.last()),
        };
        self.end(0, vec![self.journal_event(start, call, answer)]);
        is_right
    }

    async fn task(&self) {
        for _ in 0..CALLS {
            sleep(Duration::from_millis((self.below)(300))).await;
            let key = format!("{}{}", self.prefix, KEYS[(self.below)(KEYS.len() as u64) as usize]);
            match (self.below)(20) {
                0..6 => self.put(&key).await,
                6..8 => self.update(&key).await,
                8..10 => self.delete(&key).await,
                10 => self.delete_range().await,
                11..13 => self.append().await,
                13 => _ = self.read_journal(None).await,
                14 => _ = self.read_journal(Some(Duration::from_millis((self.below)(3000)))).await,
                15 => _ = self.get(&key, true).await,
                _ => _ = self.get(&key, false).await,
            }
        }
    }
}

/// What a program does. Without what the test tells it, nothing.
#[compio::test]
#[ignore = "only the test below starts it"]
async fn program_of_the_test() {
    let Ok(address) = std::env::var("OUROBLOB_TEST_OXIA") else { return };
    let (client, prefix) = (number("OUROBLOB_TEST_CLIENT", 0), std::env::var("OUROBLOB_TEST_PREFIX"));
    let random = RefCell::new(fastrand::Rng::with_seed(number("OUROBLOB_TEST_SEED", 0)));
    let below = |limit: u64| random.borrow_mut().u64(..limit.max(1));
    let write = |line| println!("{LINE}{}", serde_json::to_string(&line).expect("it can be written"));
    let user = User {
        ouroblob: connect(&address, &format!("program {client}"), CONNECTS).await,
        client: client as usize,
        prefix: prefix.expect("the test says it"),
        values: Cell::new(client * 1_000_000),
        calls: Cell::default(),
        known: RefCell::default(),
        has_doubt: Cell::default(),
        below: &below,
        write: &write,
    };
    join_all((0..TASKS).map(|_| user.task())).await;
    close(&user.ouroblob).await;
}

/// What the keys of the users are in.
enum Oxia {
    /// One server, which is killed and started again.
    One(Box<UsersServer>),
    /// Three, of which one is killed, stopped or told to end.
    Three(OxiaCluster),
}

impl Oxia {
    /// Returns the address of any server.
    fn address(&self, below: impl Fn(u64) -> u64) -> &str {
        match self {
            Self::One(server) => server.address(),
            Self::Three(cluster) => {
                let addresses = cluster.addresses();
                &addresses[below(addresses.len() as u64) as usize]
            }
        }
    }

    fn last_lines(&self) -> String {
        match self {
            Self::One(server) => server.last_lines(),
            Self::Three(cluster) => cluster.last_lines(),
        }
    }

    /// Lets something happen to it, and says so each time.
    async fn disturb(&self, below: impl Fn(u64) -> u64, note: impl Fn()) {
        match self {
            Self::One(server) => {
                sleep(Duration::from_millis(5000 + below(40_000))).await;
                tracing::warn!("Oxia is killed");
                server.kill();
                note();
                sleep(Duration::from_millis(below(5000))).await;
                server.restart();
                note();
                tracing::warn!("Oxia is started again");
            }
            Self::Three(cluster) => {
                sleep(Duration::from_millis(3000 + below(10_000))).await;
                let server = below(cluster.addresses().len() as u64) as usize;
                let signal = |signal: &str| {
                    tracing::warn!("server {server} of Oxia gets {signal}");
                    cluster.signal(server, signal);
                    note();
                };
                match below(4) {
                    0 | 1 => signal("KILL"),
                    2 => signal("TERM"),
                    _ => {
                        signal("STOP");
                        sleep(Duration::from_millis(below(10_000))).await;
                        signal("CONT");
                    }
                }
            }
        }
    }
}

/// A program that runs, and what it has written so far.
struct Program {
    child: Child,
    lines: Receiver<String>,
    open: BTreeMap<u64, Vec<Told>>,
}

impl Program {
    fn start(client: u64, prefix: &str, seed: u64, oxia: &str) -> Self {
        let mut command = Command::new(std::env::current_exe().expect("this program"));
        let mut child = command
            .args(["--ignored", "--exact", "--nocapture", "values::program_of_the_test"])
            .env("OUROBLOB_TEST_OXIA", oxia)
            .env("OUROBLOB_TEST_CLIENT", client.to_string())
            .env("OUROBLOB_TEST_PREFIX", prefix)
            .env("OUROBLOB_TEST_SEED", seed.to_string())
            .stdout(Stdio::piped())
            .spawn()
            .expect("starts itself");
        let stdout = BufReader::new(child.stdout.take().expect("it is piped"));
        let (sender, lines) = mpsc::channel();
        thread::spawn(move || stdout.lines().map_while(Result::ok).try_for_each(|line| sender.send(line)));
        Self { child, lines, open: BTreeMap::new() }
    }

    /// Notes what it has written since the last time.
    fn note(&mut self, all: &mut Vec<Told>) {
        for line in self.lines.try_iter() {
            // The test of the program has lines of its own, also in front of the first one of these
            let Some((_, line)) = line.split_once(LINE) else { continue };
            // Its last line can be cut off when it is killed
            match serde_json::from_str(line) {
                Ok(Line::Begins(call, told)) => _ = self.open.insert(call, told),
                Ok(Line::Ends(call, told)) => {
                    self.open.remove(&call);
                    all.extend(told);
                }
                Err(_) => {}
            }
        }
    }

    /// Notes the last things that it has written, and what it hasn't heard an answer of.
    fn finish(mut self, all: &mut Vec<Told>) {
        // It has ended, so these do, too
        let rest: Vec<_> = self.lines.iter().collect();
        let (sender, lines) = mpsc::channel();
        rest.into_iter().for_each(|line| sender.send(line).expect("it is open"));
        self.lines = lines;
        self.note(all);
        all.extend(std::mem::take(&mut self.open).into_values().flatten());
    }
}

impl Drop for Program {
    /// Ends it if the test fails. One that is stopped would stay for ever, and with it whoever reads what
    /// the test prints.
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Watches the keys of a round from its start, until this is dropped.
async fn watch(ouroblob: &Ouroblob, prefix: &str, with_current: bool, watched: &RefCell<Vec<Watched>>) {
    let mut events = loop {
        let watch = ouroblob.watch(prefix).prefix();
        let watch = if with_current { watch.with_current() } else { watch };
        if let Ok(events) = watch.await {
            break events;
        }
        sleep(Duration::from_millis(200)).await;
    };
    let (key, since, heard) = (prefix.to_owned(), now(), Vec::new());
    let index = watched.borrow().len();
    watched.borrow_mut().push(Watched { key, is_prefix: true, with_current, since, heard });
    while let Some(event) = events.next().await {
        let heard = match event {
            // The entries of the journal have keys, too
            Event::Put { key, .. } | Event::Delete { key } if key.contains(":journal") => continue,
            Event::Put { key, version, .. } => Heard::Put(key, version.id),
            Event::Delete { key } => Heard::Delete(key),
            Event::DeleteRange { start, end } => Heard::DeleteRange(start, end),
            Event::Current => Heard::Current,
            Event::Missed => Heard::Missed,
            event => panic!("nobody knows what this is: {event:?}"),
        };
        watched.borrow_mut()[index].heard.push((now(), heard));
    }
    panic!("its client is open");
}

/// Returns how each key is by the last reads, which have found it as it stays.
fn last(events: &[KeyEvent], prefix: &str) -> HashMap<String, Last> {
    let last = KEYS.map(|key| {
        let key = format!("{prefix}{key}");
        let of_key = || events.iter().filter(|event| event.key == key);
        let read = of_key().filter(|event| matches!(event.answer, KeyAnswer::Found(_)));
        let version = match read.max_by_key(|event| event.start).expect("it was read").answer {
            KeyAnswer::Found(found) => found.map(|(_, written)| written.id),
            _ => None,
        };
        let changed = of_key().find(|event| match event.answer {
            KeyAnswer::Put(written) => Some(written.id) == version,
            _ => false,
        });
        (key, Last { version, changed: changed.map_or(Duration::ZERO, |event| event.start) })
    });
    last.into()
}

#[compio::test]
#[ignore = "it takes as long as one wants: `just values-consistency`"]
async fn test_all_programs_can_be_right() {
    run(Oxia::One(Box::new(UsersServer::start()))).await;
}

#[compio::test]
#[ignore = "it takes as long as one wants: `just leaders-consistency`"]
async fn test_programs_are_right_while_leaders_change() {
    run(Oxia::Three(OxiaCluster::start())).await;
}

async fn run(oxia: Oxia) {
    let time = Duration::from_secs(number("OUROBLOB_CONSISTENCY_SECONDS", 60));
    let seed = number("OUROBLOB_CONSISTENCY_SEED", fastrand::u64(..));
    eprintln!("the seed is {seed}, but the processes go their own ways");
    // The client of Oxia says when it loses a connection, and when it gives up
    _ = tracing_subscriber::fmt().with_max_level(tracing::Level::WARN).with_test_writer().try_init();
    tracing::warn!("by the clock of all events, it is {:?}", now());
    let random = RefCell::new(fastrand::Rng::with_seed(seed));
    let below = |limit: u64| random.borrow_mut().u64(..limit.max(1));
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
    if let Err(error) = FileSystem::disk(&Directory::open(dir.path()).await.expect("opens it")).await {
        eprintln!("skipped: {error}");
        return;
    }
    // Until it has its namespaces. No node starts without them, and a client begins no cluster
    let options = OxiaOptions { namespace: "default".to_owned(), ..OxiaOptions::new(oxia.address(below)) };
    let started = Instant::now();
    while let Err(error) = OxiaMeta::connect(options.clone()).await
        && !matches!(error, ouroblob_meta::Error::NoCluster { .. })
    {
        assert!(started.elapsed() < PATIENCE, "{error}");
        sleep(Duration::from_millis(200)).await;
    }
    let nodes: Vec<_> = (1..=NODES).map(|id| start_node(dir.path(), id, oxia.address(below), None)).collect();
    let keep = async || loop {
        nodes.iter().for_each(Restarted::keep);
        sleep(Duration::from_millis(50)).await;
    };
    // This client lives through all of it
    let ouroblob = until(connect(oxia.address(below), "the test", PATIENCE), keep()).await;

    let is_in = |key: &str, start: &str, end: &str| {
        let order = KeyOrder::Hierarchical;
        order.compare(key, start).is_ge() && (end.is_empty() || order.compare(key, end).is_lt())
    };
    let (end, clients, helped) = (Instant::now() + time, Cell::new(0), Cell::new(0));
    let (mut round, mut answers, mut twice, mut soon, mut kills) = (0, 0, 0, 0, 0);
    while Instant::now() < end {
        round += 1;
        let prefix = format!("round{round}-");
        let told = RefCell::new(Vec::<Told>::new());
        let next = || {
            clients.set(clients.get() + 1);
            Program::start(clients.get(), &prefix, below(u64::MAX), oxia.address(below))
        };
        let mut programs: Vec<_> = (0..PROGRAMS).map(|_| next()).collect();
        let is_over = Cell::new(false);
        let work = async {
            // So many are killed, and others take their places
            let (mut left, stopped) = (3, RefCell::new(Vec::new()));
            while !programs.is_empty() {
                sleep(Duration::from_millis(100)).await;
                let mut index = 0;
                while index < programs.len() {
                    programs[index].note(&mut told.borrow_mut());
                    let is_killed = left > 0 && below(200) == 0;
                    if below(300) == 0 {
                        // It hears nothing for a while, also longer than its session lasts
                        let pid = Pid::from_child(&programs[index].child);
                        let _ = kill_process(pid, Signal::STOP);
                        stopped
                            .borrow_mut()
                            .push((Instant::now() + Duration::from_millis(below(25_000)), pid));
                    }
                    stopped.borrow_mut().retain(|(end, pid)| {
                        let is_over = Instant::now() >= *end;
                        if is_over {
                            // It may have been killed since
                            let _ = kill_process(*pid, Signal::CONT);
                        }
                        !is_over
                    });
                    if is_killed {
                        programs[index].child.kill().expect("it is there");
                        (left, kills) = (left - 1, kills + 1);
                    }
                    let ended = if is_killed {
                        Some(programs[index].child.wait().expect("its status"))
                    } else {
                        programs[index].child.try_wait().expect("its status")
                    };
                    let Some(status) = ended else {
                        index += 1;
                        continue;
                    };
                    assert!(is_killed || status.success(), "a program has failed: {status}");
                    programs.swap_remove(index).finish(&mut told.borrow_mut());
                    if is_killed {
                        programs.push(next());
                    }
                }
            }
            is_over.set(true);
        };
        let disturb_nodes = async {
            while !is_over.get() {
                sleep(Duration::from_millis(below(10_000))).await;
                nodes[below(NODES as u64) as usize].disturb(below).await;
            }
        };
        let disturb_oxia = async {
            while !is_over.get() {
                let note = || nodes.iter().for_each(|node| node.oxia_disturbed.set(Some(Instant::now())));
                oxia.disturb(below, note).await;
            }
        };
        let (watched, notes) = (RefCell::new(Vec::<Watched>::new()), RefCell::new(Vec::new()));
        let write = |line| {
            if let Line::Ends(_, told) = line {
                notes.borrow_mut().extend(told);
            }
        };
        // The one that reads all at the end
        let user = User {
            ouroblob: ouroblob.clone(),
            client: 0,
            prefix: prefix.clone(),
            values: Cell::default(),
            calls: Cell::default(),
            known: RefCell::default(),
            has_doubt: Cell::default(),
            below: &below,
            write: &write,
        };
        let work = async {
            join(work, join(disturb_nodes, disturb_oxia)).await;
            // All programs are gone, and what belongs to them goes with their sessions
            let end = Instant::now() + PATIENCE;
            let has_helped = Cell::new(false);
            for key in KEYS {
                let key = format!("{prefix}{key}");
                loop {
                    let wrong = match at!(ouroblob.head(&key), key).fresh().await {
                        Ok(Some(found)) if found.version.session.is_some() => {
                            "outlives its session".to_owned()
                        }
                        Ok(_) => break,
                        Err(error) => {
                            // If a server hangs, its coordinator stops watching it for up to a minute or so,
                            // and doesn't see if it ends and is back within seconds: that server leads no
                            // shard any more, and nobody elects another leader. Within a round, the next
                            // server that ends helps. This changes nothing if the shards have their leaders,
                            // so a client that doesn't find them is still wrong
                            if let Oxia::Three(cluster) = &oxia
                                && Instant::now() + PATIENCE / 2 >= end
                                && !has_helped.replace(true)
                            {
                                helped.set(helped.get() + 1);
                                tracing::warn!(
                                    "Oxia gets help, its coordinator starts again. It said:\n{}",
                                    oxia.last_lines()
                                );
                                cluster.restart_coordinator();
                            }
                            format!("can't be read: {error}")
                        }
                    };
                    let is_late = Instant::now() >= end;
                    assert!(!is_late, "{key} {wrong}, after {PATIENCE:?}. Oxia says:\n{}", oxia.last_lines());
                    sleep(Duration::from_millis(500)).await;
                }
                while !user.get(&key, true).await {
                    assert!(Instant::now() < end, "{key} can't be read");
                    sleep(Duration::from_millis(500)).await;
                }
            }
            while !user.read_journal(None).await {
                assert!(Instant::now() < end, "the journal can't be read");
                sleep(Duration::from_millis(500)).await;
            }
            // For the changes that come last. The client of Oxia tries again after up to 30 seconds, so
            // they can be late, but they must come
            sleep(Duration::from_secs(5)).await;
            let mut keys = Vec::new();
            for told in told.borrow().iter().chain(&*notes.borrow()) {
                if let Told::Key(event) = told {
                    keys.push(event.clone());
                }
            }
            let (last, waits) = (last(&keys, &prefix), Instant::now());
            let is_wrong = |watched: &Watched| check_watch(watched, &last, is_in).is_err();
            while watched.borrow().iter().any(is_wrong) && waits.elapsed() < PATIENCE {
                sleep(Duration::from_millis(100)).await;
            }
            if waits.elapsed() >= Duration::from_millis(100) {
                tracing::warn!("a watcher was wrong for {:?} longer than 5 seconds", waits.elapsed());
            }
        };
        let watch =
            join(watch(&ouroblob, &prefix, true, &watched), watch(&ouroblob, &prefix, false, &watched));
        until(async { _ = select(pin!(work), pin!(watch)).await }, keep()).await;
        nodes.iter().for_each(Restarted::check_logs);

        let (mut keys, mut journal) = (Vec::new(), Vec::new());
        for told in told.into_inner().into_iter().chain(notes.into_inner()) {
            match told {
                Told::Key(event) => keys.push(event),
                Told::Journal(event) => journal.push(event),
            }
        }
        answers += keys.len() + journal.len();
        let last = last(&keys, &prefix);
        // The client of Oxia may send a change twice. That is known, and only another one can change it
        let changes = check_keys_sent_twice(&keys, STALENESS)
            .unwrap_or_else(|wrong| panic!("seed {seed}, round {round}: {wrong}"));
        for change in changes {
            let took = change.end - change.start;
            eprintln!("known limit, a change was sent twice, and answered after {took:?}: {change:?}");
            twice += 1;
            // The client says that this can't be
            soon += usize::from(took < Duration::from_millis(100) && change.answer != KeyAnswer::Unknown);
        }
        check_journal(&journal).unwrap_or_else(|wrong| panic!("seed {seed}, round {round}: {wrong}"));
        for watched in &*watched.borrow() {
            check_watch(watched, &last, is_in)
                .unwrap_or_else(|wrong| panic!("seed {seed}, round {round}: {wrong}\n{:#?}", watched.heard));
        }
        eprintln!(
            "{round} rounds, {answers} answers, {kills} programs killed, and {twice} changes that were sent \
             twice and seen, of which {soon} had their answer within 100 ms: all else is right. \
             Oxia needed help {} times",
            helped.get()
        );
    }
    close(&ouroblob).await;
}
