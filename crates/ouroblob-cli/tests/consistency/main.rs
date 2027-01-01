//! Clients that write, read, list and delete the same objects through several gateways,
//! while real processes are killed and the network fails. All that the clients were told
//! must be true. `just consistency` runs it for as long as one wants.
#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

#[path = "../program/aging.rs"]
mod aging;
#[path = "../program/process.rs"]
#[allow(dead_code, reason = "the tests of the program use the rest")]
mod process;
mod proxy;
mod report;
mod values;

use std::cell::Cell;
use std::cell::RefCell;
use std::convert::Infallible;
use std::fs;
use std::net::Ipv4Addr;
use std::net::TcpListener;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join3;
use futures_util::future::select;
use ouroblob_shelf::Directory;
use ouroblob_shelf::FileSystem;
use ouroblob_test_history::Round;
use ouroblob_test_history::Target;
use ouroblob_test_history::Workload;
use ouroblob_test_history::check_but_repeats;
use ouroblob_test_s3::ACCESS_KEY;
use ouroblob_test_s3::Day;
use ouroblob_test_s3::DayOptions;
use ouroblob_test_s3::PASSING;
use ouroblob_test_s3::S3Clients;
use ouroblob_test_s3::SECRET_KEY;
use rustix::process::Signal;

use crate::process::Node;
use crate::proxy::Network;
use crate::proxy::Proxy;

const NODES: usize = 3;
const GATEWAYS: usize = 3;
/// How long Oxia may take to have all leaders again after something has happened to it.
const ELECTION: Duration = Duration::from_secs(10);
/// How often in a row a node may not get its id. Each time takes more than 20 seconds.
const UNCLAIMED: u32 = 10;

/// A process that is killed and started again.
struct Restarted {
    name: String,
    start: Box<dyn Fn() -> Node>,
    process: RefCell<Node>,
    since: Cell<Instant>,
    /// Whether something happens to it now. It is started again only after that.
    is_disturbed: Cell<bool>,
    /// The signals that it got and that end it.
    told: RefCell<Vec<Signal>>,
    /// How long it may take to stop, and since when it could do so without a disturbance.
    stops_within: Duration,
    stops_since: Cell<Option<Instant>>,
    /// How it has ended before.
    ends: RefCell<Vec<String>>,
    /// When something has happened to Oxia itself for the last time.
    oxia_disturbed: Cell<Option<Instant>>,
    /// How often in a row it has ended as it didn't get its id.
    unclaimed: Cell<u32>,
    /// Between it and Oxia, unless that only answers under its own address.
    oxia: Option<Proxy>,
    /// Between the gateways and it, if it is a node.
    data: Option<Proxy>,
}

impl Restarted {
    fn new(
        name: String,
        oxia: Option<Proxy>,
        data: Option<Proxy>,
        start: impl Fn() -> Node + 'static,
    ) -> Self {
        // For the requests, the changes and the store, or for the calls, the volumes and the
        // claims, and some more on a slow machine
        let stops_within = Duration::from_secs(if data.is_none() { 18 + 12 } else { 30 + 15 });
        let (is_disturbed, told, stops_since, ends, oxia_disturbed, unclaimed) = Default::default();
        Self {
            name,
            process: RefCell::new(start()),
            start: Box::new(start),
            since: Cell::new(Instant::now()),
            is_disturbed,
            told,
            stops_within,
            stops_since,
            ends,
            oxia_disturbed,
            unclaimed,
            oxia,
            data,
        }
    }

    /// Starts it again if it has ended, also long after it was told to: it may take a while for
    /// what it is doing.
    ///
    /// # Panics
    ///
    /// When it has ended by itself or in another way than it should, or doesn't end.
    fn keep(&self) {
        if self.is_disturbed.get() {
            return;
        }
        let ended = self.process.borrow_mut().ended();
        let Some(status) = ended else {
            let took = self.stops_since.get().map(|since| since.elapsed());
            assert!(took <= Some(self.stops_within), "{} doesn't stop: {took:?} since SIGTERM", self.name);
            return;
        };
        let told = self.told.take();
        let end = format!(
            "{} has ended after {:?}: {status}, told {told:?}",
            self.name,
            self.since.get().elapsed()
        );
        // It may get one before it listens to signals
        let is_told = told.iter().any(|told| status.signal() == Some(told.as_raw()));
        let is_right = is_told || (told.contains(&Signal::TERM) && status.success());
        let process = self.process.borrow();
        let lines = process.lines();
        // Nobody can start without Oxia, which may be away here
        let needs_oxia =
            self.oxia.is_none() && lines.last().is_some_and(|line| line.contains("the meta store"));
        // A new leader of Oxia counts the time of each session from its start, also that of a node that
        // has crashed. The next one waits for it, but not for ever, and then somebody has to start it again
        let is_unclaimed = status.code() == Some(1)
            && lines.last().is_some_and(|line| line.contains("another process runs as node"))
            && self
                .oxia_disturbed
                .get()
                .is_some_and(|at| at.elapsed() < self.since.get().elapsed() + ELECTION);
        self.unclaimed.set(if is_unclaimed { self.unclaimed.get() + 1 } else { 0 });
        assert!(
            is_right || needs_oxia || (is_unclaimed && self.unclaimed.get() <= UNCLAIMED),
            "{end}, which it should not: {:#?}",
            &lines[lines.len().saturating_sub(5)..]
        );
        drop(lines);
        drop(process);
        self.check_logs();
        self.ends.borrow_mut().push(end);
        self.restart();
    }

    /// Starts it again. If it still runs, it is killed.
    fn restart(&self) {
        self.told.take();
        self.stops_since.take();
        self.process.replace((self.start)());
        self.since.set(Instant::now());
    }

    /// Looks for a thread or a task that has panicked, which may not end the process.
    ///
    /// # Panics
    ///
    /// When there was one.
    fn check_logs(&self) {
        let process = self.process.borrow();
        let lines = process.lines();
        let panicked = lines.iter().position(|line| line.contains("panicked at"));
        if let Some(at) = panicked {
            let all = &lines[at..lines.len().min(at + 5)];
            panic!("something in {} has panicked: {all:#?}", self.name);
        }
    }

    /// Lets something happen to it, and waits until it is over.
    async fn disturb(&self, below: impl Fn(u64) -> u64) {
        let longest = [500, 5000, 20_000][below(3) as usize];
        let signal = |signal| {
            // It may have ended by itself
            if self.process.borrow_mut().runs() {
                self.process.borrow().signal(signal);
                if [Signal::KILL, Signal::TERM].contains(&signal) {
                    self.told.borrow_mut().push(signal);
                }
            }
        };
        self.is_disturbed.set(true);
        let cut = |network| match &self.oxia {
            Some(oxia) => oxia.set(network),
            // It hears nothing then, either
            None => signal(Signal::STOP),
        };
        match below(7) {
            0 | 1 => signal(Signal::KILL),
            2 => signal(Signal::TERM),
            3 => signal(Signal::STOP),
            4 => cut(Network::Cut),
            5 => cut(Network::Stalled),
            _ => {
                let network = [Network::Cut, Network::Stalled][below(2) as usize];
                self.data.as_ref().map_or_else(|| cut(network), |data| data.set(network));
            }
        }
        sleep(Duration::from_millis(below(longest))).await;
        signal(Signal::CONT);
        self.oxia.iter().for_each(|oxia| oxia.set(Network::Works));
        self.data.iter().for_each(|data| data.set(Network::Works));
        self.stops_since.set((!self.told.borrow().is_empty()).then(Instant::now));
        self.is_disturbed.set(false);
    }
}

/// Does something else, too, until the work is done.
async fn until<T>(work: impl Future<Output = T>, meanwhile: impl Future<Output = Infallible>) -> T {
    match select(pin!(work), pin!(meanwhile)).await {
        Either::Left((done, _)) => done,
        Either::Right((never, _)) => match never {},
    }
}

/// Returns an address that nobody listens on, and that nobody else gets while a process is down:
/// its port is one that the system never gives out by itself.
fn free_address() -> String {
    let range = fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").expect("reads it");
    let first = range.split_whitespace().next().and_then(|first| first.parse().ok()).expect("a number");
    assert!(first > 11_000, "there are too few ports that the system doesn't give out: {range}");
    loop {
        // Another test may run at the same time
        let ip = Ipv4Addr::new(127, fastrand::u8(1..), fastrand::u8(..), fastrand::u8(1..255));
        if let Ok(listener) = TcpListener::bind((ip, fastrand::u16(10_000..first))) {
            return listener.local_addr().expect("its address").to_string();
        }
    }
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().expect("a number"))
}

/// What a program needs in its config to reach Oxia.
fn section(oxia: &str) -> String {
    format!("[oxia]\naddress = \"{oxia}\"\nnamespace = \"default\"\n")
}

/// Starts a node with one disk below `dir`, which reaches Oxia at that address, or through a proxy, and
/// has a proxy to its clients.
fn start_node(dir: &Path, id: usize, address: &str, oxia: Option<Proxy>) -> Restarted {
    let address = oxia.as_ref().map_or(address, |oxia| &oxia.address);
    let shelves = dir.join(format!("node{id}"));
    fs::create_dir_all(shelves.join("disk1")).expect("creates it");
    let listen = free_address();
    let data = Proxy::start(listen.clone());
    let config = format!(
        "id = {id}\ndir = {shelves:?}\nallow_unmounted = true\n\
         cluster.insecure_internal = true\n\
         server = {{ listen = \"{listen}\", advertise = \"{}\", internal_listen = \"{}\", slots = 2 }}\n{}",
        data.address,
        free_address(),
        section(address)
    );
    Restarted::new(format!("node {id}"), oxia, Some(data), move || Node::start(&config))
}

/// Real processes, and all that is between them.
struct Cluster {
    nodes: Vec<Restarted>,
    gateways: Vec<Restarted>,
    /// It deletes what is old enough. The clients don't notice whether it works.
    compactor: Restarted,
    dir: tempfile::TempDir,
}

impl Cluster {
    /// Starts it, and makes clients of it, whose connections are encrypted with every other
    /// seed. Returns nothing if it can't run here.
    async fn start(bucket: &str, seed: u64) -> Option<(Self, S3Clients)> {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
        if let Err(error) = FileSystem::disk(&Directory::open(dir.path()).await.expect("opens it")).await {
            eprintln!("skipped: {error}");
            return None;
        }
        let oxia = || Proxy::start(ouroblob_test_oxia::address().to_owned());
        let nodes: Vec<_> = (1..=NODES).map(|id| start_node(dir.path(), id, "", Some(oxia()))).collect();
        let addresses: Vec<_> = (0..GATEWAYS).map(|_| free_address()).collect();
        let certificate = rcgen::generate_simple_self_signed(["s3.test".to_owned()]).expect("makes it");
        let (file, key) = (dir.path().join("tls.crt"), dir.path().join("tls.key"));
        fs::write(&file, certificate.cert.pem()).expect("writes it");
        fs::write(&key, certificate.signing_key.serialize_pem()).expect("writes it");
        let is_encrypted = seed.is_multiple_of(2);
        let tls =
            format!("certificate = \"${{file:{}}}\"\nkey = \"${{file:{}}}\"", file.display(), key.display());
        let tls = if is_encrypted { format!("[gateway.tls]\n{tls}\n") } else { String::new() };
        let start_gateway = |(number, address): (usize, &String)| {
            let oxia = oxia();
            let config = format!(
                "{}[gateway]\nlisten = \"{address}\"\nthreads = 2\n{tls}\
             [[gateway.keys]]\naccess_key = \"{ACCESS_KEY}\"\nsecret_key = \"{SECRET_KEY}\"\n",
                section(&oxia.address)
            );
            Restarted::new(format!("gateway {number}"), Some(oxia), None, move || {
                Node::start_gateway(&config)
            })
        };
        let gateways: Vec<_> = addresses.iter().enumerate().map(start_gateway).collect();
        let oxia = oxia();
        let config = format!("interval = \"1s\"\n{}", section(&oxia.address));
        let compactor =
            Restarted::new("compactor".to_owned(), Some(oxia), None, move || Node::start_compactor(&config));

        let gateway_address = |address: &String| Some(address.parse().expect("an address"));
        let clients = S3Clients {
            gateways: RefCell::new(addresses.iter().map(gateway_address).collect()),
            bucket: bucket.to_owned(),
            access_key: ACCESS_KEY.to_owned(),
            secret_key: SECRET_KEY.to_owned(),
            tls: is_encrypted.then(|| S3Clients::trust(&certificate.cert.pem(), "s3.test")),
            random: RefCell::new(fastrand::Rng::with_seed(seed)),
            versions: RefCell::default(),
            answers: RefCell::default(),
            has_tags: true,
        };
        Some((Self { nodes, gateways, compactor, dir }, clients))
    }
}

impl Cluster {
    fn all(&self) -> impl Iterator<Item = &Restarted> {
        self.nodes.iter().chain(&self.gateways).chain([&self.compactor])
    }

    /// Keeps all processes running until some work is done, also after the last thing has
    /// happened to them.
    async fn keep(&self) -> Infallible {
        loop {
            self.all().for_each(Restarted::keep);
            sleep(Duration::from_millis(50)).await;
        }
    }
}

#[compio::test]
#[ignore = "it takes as long as one wants: `just consistency`"]
async fn test_all_answers_can_be_true() {
    let time = Duration::from_secs(number("OUROBLOB_CONSISTENCY_SECONDS", 60));
    // A gateway that is cut off from Oxia remembers something for up to 10 seconds
    let staleness = Duration::from_millis(number("OUROBLOB_CONSISTENCY_STALENESS_MS", 11_000));
    let is_mixed = number("OUROBLOB_CONSISTENCY_MIXED", 0) > 0;
    let seed = number("OUROBLOB_CONSISTENCY_SEED", fastrand::u64(..));
    eprintln!("the seed is {seed}, but the processes go their own ways");

    let Some((cluster, clients)) = Cluster::start("consistency", seed).await else { return };
    let Cluster { nodes, gateways, compactor, .. } = &cluster;
    let workload = Workload::new(clients, "");
    let clients = workload.target();
    let make = async {
        assert!(clients.make_bucket(Duration::from_secs(60)).await, "no bucket can be made");
    };
    let print = async |prefix: String| report::print(&cluster, clients, &prefix).await;
    report::or_report(until(make, cluster.keep()), async || print(String::new()).await).await;
    let meta = aging::connect().await;

    let end = Instant::now() + time;
    let round = Round {
        gateways: GATEWAYS,
        clients: 12,
        requests: 100,
        objects: 6,
        is_mixed,
        pause: Duration::from_millis(400),
        patience: Duration::from_secs(120),
    };
    let (mut rounds, mut requests, mut answered, mut repeated, expiries) = (0, 0, 0, 0, Cell::new(0));
    // Which lines of which process were counted
    let noted = Cell::new((compactor.since.get(), 0));
    while Instant::now() < end {
        let is_over = Cell::new(false);
        let disturb_any = async |some: &[Restarted], calm: u64| {
            while !is_over.get() {
                sleep(Duration::from_millis(clients.below(calm))).await;
                some[clients.below(some.len() as u64) as usize].disturb(|limit| clients.below(limit)).await;
            }
        };
        let disturb_oxia = async {
            while !is_over.get() {
                sleep(Duration::from_millis(clients.below(60_000))).await;
                let all = || nodes.iter().chain(gateways).filter_map(|process| process.oxia.as_ref());
                all().for_each(|oxia| oxia.set(Network::Cut));
                sleep(Duration::from_millis(clients.below(5000))).await;
                all().for_each(|oxia| oxia.set(Network::Works));
            }
        };
        let disturb = join3(disturb_any(nodes, 10_000), disturb_any(gateways, 5000), disturb_oxia);
        // One line for each walk that has deleted some
        let note_expiries = || {
            let process = compactor.process.borrow();
            let lines = process.lines();
            let (of, seen) = noted.replace((compactor.since.get(), lines.len()));
            let seen = if of == compactor.since.get() { seen } else { 0 };
            let new = lines[seen..].iter().filter(|line| line.contains("deleted old objects"));
            expiries.update(|count| count + new.count());
        };
        // It only looks at all objects when it starts, and every hour
        let restart = async {
            while !is_over.get() {
                sleep(Duration::from_millis(clients.below(10_000))).await;
                if clients.below(4) == 0 {
                    compactor.disturb(|limit| clients.below(limit)).await;
                } else {
                    compactor.is_disturbed.set(true);
                    if compactor.process.borrow_mut().runs() {
                        compactor.process.borrow().signal(Signal::TERM);
                    }
                    let end = Instant::now() + Duration::from_secs(5);
                    while compactor.process.borrow_mut().runs() && Instant::now() < end {
                        sleep(Duration::from_millis(50)).await;
                    }
                    note_expiries();
                    compactor.restart();
                    compactor.is_disturbed.set(false);
                }
            }
        };
        // Objects that last a day are deleted while others write, read and tag them
        let expire = async {
            while !is_over.get() {
                sleep(Duration::from_millis(clients.below(1000))).await;
                aging::make_old(&meta, &["object"], PASSING.0).await;
                note_expiries();
            }
        };
        let disturb = join3(disturb, expire, restart);
        let all = async { join(disturb, workload.round(round, async { is_over.set(true) })).await.1 };
        let prefix = format!("round{}/", rounds + 1);
        let all = async {
            let events = until(all, cluster.keep()).await;
            cluster.all().for_each(Restarted::check_logs);
            events
        };
        let events = report::or_report(all, async || print(prefix).await).await;
        rounds += 1;
        requests += events.len();
        let is_answered =
            |event: &&ouroblob_test_history::Event| event.answer != ouroblob_test_history::Answer::Unknown;
        answered += events.iter().filter(is_answered).count();
        let repeats = check_but_repeats(&events, staleness).unwrap_or_else(|wrong| panic!("{wrong}"));
        for repeat in &repeats {
            eprintln!("known limit, Oxia's client has written this twice: {}: {repeat}", repeat.name);
        }
        repeated += repeats.len();
        assert!(repeated <= 1 + requests / 10_000, "{repeated} objects came back in {requests} answers");
        eprintln!(
            "{rounds} rounds, {requests} answers about objects, of which {answered} are known, \
             {repeated} writes counted twice, and {} times old ones were deleted: all else is right",
            expiries.get()
        );
    }
    assert!(expiries.get() > 0, "nothing was ever old enough to be deleted");
}

/// What `ouroblob-day` does in a cluster, for a moment.
#[compio::test]
async fn test_objects_outlive_faults_and_lost_ones_are_noticed() {
    let seed = number("OUROBLOB_DAY_SEED", fastrand::u64(..));
    eprintln!("the seed is {seed}, but the processes go their own ways");
    let Some((cluster, clients)) = Cluster::start("day", seed).await else { return };
    assert!(clients.make_bucket(Duration::from_secs(60)).await, "no bucket can be made");
    let options = DayOptions {
        clients: 4,
        keep: 200 << 20,
        rate: 20 << 20,
        largest: 40 << 20,
        pause: Duration::from_millis(50),
        patience: Duration::from_secs(120),
    };
    let day = Day::new(&clients, options, "some/");
    let disturb = async {
        for some in [&cluster.nodes, &cluster.gateways] {
            some[clients.below(some.len() as u64) as usize].disturb(|limit| clients.below(limit)).await;
        }
    };
    let all = async {
        join(disturb, day.work(Duration::from_secs(12))).await;
        // Only what is old enough is copied
        let end = Instant::now() + Duration::from_secs(120);
        while day.numbers().copies == 0 && Instant::now() < end {
            day.work(Duration::from_secs(5)).await;
        }
        day.check_all().await;
        let numbers = day.numbers();
        eprintln!("{numbers}");
        assert_eq!(day.wrong(), Vec::<String>::new());
        assert!(
            numbers.written > 20 && numbers.reads > 20 && numbers.lists > 0 && numbers.copies > 0,
            "{numbers}"
        );
        assert!(numbers.tags > 20, "{numbers}");

        // A day later, those that only last so long are gone, and no others
        let passing = day.end_passing();
        assert!(!passing.is_empty(), "nothing has these tags");
        let old = aging::make_old(&aging::connect().await, &["object"], PASSING.0).await;
        assert!(old >= passing.len(), "{old} records of {passing:?} are old now");
        // It looks at all objects when it starts
        let compactor = &cluster.compactor;
        if compactor.process.borrow_mut().runs() {
            compactor.process.borrow().signal(Signal::TERM);
            compactor.process.borrow_mut().exit();
        }
        compactor.restart();
        let end = Instant::now() + Duration::from_secs(120);
        for name in &passing {
            while clients
                .send(0, "HEAD", name, &[], &[], Vec::new())
                .await
                .is_none_or(|sent| sent.status != 404)
            {
                assert!(Instant::now() < end, "{name} is still there");
                sleep(Duration::from_millis(200)).await;
            }
        }
        day.check_all().await;
        assert_eq!(day.wrong(), Vec::<String>::new());

        // One that is gone without its knowledge
        for number in 1..100 {
            clients.send(0, "DELETE", &format!("some/0/{number} ü+&"), &[], &[], Vec::new()).await;
        }
        day.check_all().await;
        let wrong = day.wrong().join("\n");
        assert!(wrong.contains("404 NoSuchKey") && wrong.contains("are not in it"), "{wrong}");
    };
    // What was told to stop may take longer than the disturbance
    until(all, cluster.keep()).await;
}
