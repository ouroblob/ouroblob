//! A cluster that goes from an older version to this one while clients use it: real processes,
//! and a real Oxia. All that the clients were told must be true, and nothing may be lost.
//!
//! `just upgrade-test` runs each test with an older version by itself: they raise the format of their
//! Oxia, and nothing old can start with it after that.
#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

#[path = "../program/aging.rs"]
#[allow(dead_code, reason = "the other tests use the rest")]
mod aging;
#[path = "../program/process.rs"]
#[allow(dead_code, reason = "the tests of the program use the rest")]
mod process;

use std::cell::Cell;
use std::cell::RefCell;
use std::fs;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::future::join3;
use ouroblob::Ouroblob;
use ouroblob_catalog::Checks as _;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_catalog::RunningCheck;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Cluster as _;
use ouroblob_meta::EVEN_GUARDS;
use ouroblob_meta::GUARD_COUNT;
use ouroblob_meta::GUARDS;
use ouroblob_meta::Meta as _;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::Records as _;
use ouroblob_meta::guard_keys;
use ouroblob_meta::now_ms;
use ouroblob_shelf::Directory;
use ouroblob_shelf::FileSystem;
use ouroblob_test_history::Answer;
use ouroblob_test_history::Condition;
use ouroblob_test_history::Round;
use ouroblob_test_history::Target;
use ouroblob_test_history::Workload;
use ouroblob_test_history::check;
use ouroblob_test_s3::ACCESS_KEY;
use ouroblob_test_s3::Response;
use ouroblob_test_s3::S3Clients;
use ouroblob_test_s3::SECRET_KEY;
use ouroblob_trust::Secrets;
use ouroblob_trust::Trust;
use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::CertifiedIssuer;
use rcgen::IsCa;
use rcgen::KeyPair;
use rustix::process::Signal;
use tempfile::TempDir;

use crate::process::Node as Process;
use crate::process::program;

/// One more than there are copies, so that one can always be away.
const NODES: usize = 4;
const GATEWAYS: usize = 3;
/// How many objects are written before the upgrade, and read after each step.
const KEPT: u64 = 60;
/// Their versions, which no others have.
const FIRST_KEPT: u64 = 1 << 40;
/// How many processes are killed while an upgrade is halfway.
const KILLS: usize = 6;
/// How long a part may take to stop or to start.
const PATIENCE: Duration = Duration::from_secs(60);
/// How long nothing may work at most while parts are replaced, for a client that asks another
/// gateway when one fails.
const LONGEST_GAP: Duration = Duration::from_secs(15);
/// That of the older version.
const OLD_FORMAT: u32 = 2;
/// A request that takes longer than that is worth a line.
const SLOW: Duration = Duration::from_secs(1);
const SECRET: &str = "the secret of a cluster for tests";

/// Which program a part runs, and what it is told. All have the secret.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Old,
    New,
    /// The new one on its way to TLS: it lets in those with it, too.
    AcceptBoth,
    /// It also uses TLS to connect.
    Use,
    /// Nobody gets in without TLS.
    Only,
}

/// A process of the cluster.
struct Part {
    /// What it is: the argument of the program.
    what: &'static str,
    /// Where it listens. The compactor doesn't.
    address: String,
    config: String,
    stage: Cell<Stage>,
    process: RefCell<Process>,
}

impl Part {
    fn new(what: &'static str, address: String, config: String, stage: Stage) -> Self {
        let process = RefCell::new(Self::start(what, &config, stage));
        Self { what, address, config, stage: Cell::new(stage), process }
    }

    fn start(what: &str, config: &str, stage: Stage) -> Process {
        let program = if stage == Stage::Old { old_program() } else { program() };
        Process::run(program, what, &Self::config(config, stage))
    }

    fn config(config: &str, stage: Stage) -> String {
        let config = format!("{config}[cluster]\nsecret = \"{SECRET}\"\n");
        let step = match stage {
            Stage::Old | Stage::New => return config,
            Stage::AcceptBoth => "step = \"accept-both\"\n",
            Stage::Use => "step = \"use\"\n",
            Stage::Only => "",
        };
        format!("{config}{}{step}", certificates())
    }

    /// Ends it with a signal, and starts what it should be then.
    async fn replace(&self, signal: Signal, stage: Stage) {
        self.process.borrow().signal(signal);
        let end = Instant::now() + PATIENCE;
        while self.process.borrow_mut().runs() {
            if Instant::now() >= end {
                panic!("{} doesn't stop:\n{}", self.what, self.process.borrow().news());
            }
            sleep(Duration::from_millis(20)).await;
        }
        eprintln!("{} {}: {:?} -> {stage:?} with {signal:?}", self.what, self.address, self.stage.get());
        self.stage.set(stage);
        *self.process.borrow_mut() = Self::start(self.what, &self.config, stage);
        if self.what == "node" {
            // After a crash, Oxia lists the last process for some seconds, and this one waits for
            // that. If others are killed meanwhile, too few nodes are left
            self.until_it_says("the node runs").await;
        }
    }

    /// Waits until it has a line with that in its logs, and returns all that nobody has read before.
    async fn until_it_says(&self, text: &str) -> String {
        let (end, mut logs) = (Instant::now() + PATIENCE, String::new());
        loop {
            logs += &self.process.borrow().news();
            if logs.contains(text) {
                return logs;
            }
            assert!(Instant::now() < end, "the {} never says {text:?}:\n{logs}", self.what);
            sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Returns a `[cluster.tls]` with a certificate for all parts.
fn certificates() -> &'static str {
    static SECTION: OnceLock<String> = OnceLock::new();
    SECTION.get_or_init(|| {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = || KeyPair::generate().expect("a key");
        let ca = CertifiedIssuer::self_signed(params, key()).expect("signs it");
        let (key, params) = (key(), CertificateParams::new(["127.0.0.2".to_owned()]).expect("an address"));
        let certificate = params.signed_by(&key, &ca).expect("signs it").pem();
        format!(
            "[cluster.tls]\nca = '''{}'''\ncertificate = '''{certificate}'''\nkey = '''{}'''\n",
            ca.pem(),
            key.serialize_pem()
        )
    })
}

fn old_program() -> Command {
    let mut program = Command::new(std::env::var_os("OUROBLOB_OLD").expect("the path of the old program"));
    program.env_remove("RUST_LOG");
    program
}

/// Returns an address that nobody listens on.
fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.2:0").expect("a free port");
    listener.local_addr().expect("its address").to_string()
}

fn oxia_section(oxia: &str) -> String {
    format!("[oxia]\naddress = \"{oxia}\"\nnamespace = \"default\"\n")
}

/// Runs a program to its end. Returns whether that works, and what it says.
fn run(mut program: Command, what: &str, config: &Path) -> (bool, String) {
    let output = program.arg(what).arg(config).output().expect("runs");
    let told = String::from_utf8([output.stdout, output.stderr].concat()).expect("text");
    eprintln!("{what}: {told}");
    (output.status.success(), told)
}

struct Cluster {
    nodes: Vec<Part>,
    compactor: Part,
    gateways: Vec<Part>,
    meta: OxiaMeta,
    workload: Workload<S3Clients>,
    /// The address of the Oxia.
    oxia: String,
    dir: TempDir,
}

impl Cluster {
    /// Starts one whose parts all are at that stage, with some objects in it. Nothing if the file system can't
    /// stand for disks, as in some containers.
    async fn start(stage: Stage, oxia: &str) -> Option<Self> {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
        if let Err(error) = FileSystem::disk(&Directory::open(dir.path()).await.expect("opens it")).await {
            eprintln!("skipped: {error}");
            return None;
        }
        let node = |id: usize| {
            let shelves = dir.path().join(format!("node{id}"));
            fs::create_dir_all(shelves.join("disk1")).expect("creates it");
            let (address, internal) = (free_address(), free_address());
            let config = format!(
                "id = {id}\ndir = {shelves:?}\nallow_unmounted = true\n{}[server]\nlisten = \"{address}\"\n\
                 internal_listen = \"{internal}\"\nslots = 2\n",
                oxia_section(oxia)
            );
            Part::new("node", address, config, stage)
        };
        let gateway = |_| {
            let address = free_address();
            let config = format!(
                "{}[gateway]\nlisten = \"{address}\"\nthreads = 2\n\
                 [[gateway.keys]]\naccess_key = \"{ACCESS_KEY}\"\nsecret_key = \"{SECRET_KEY}\"\n",
                oxia_section(oxia)
            );
            Part::new("gateway", address, config, stage)
        };
        let nodes: Vec<_> = (1..=NODES).map(node).collect();
        // The nodes begin the cluster, as those of the older version have done
        let options = OxiaOptions { namespace: "default".to_owned(), ..OxiaOptions::new(oxia) };
        let end = Instant::now() + PATIENCE;
        let meta = loop {
            match OxiaMeta::connect(options.clone()).await {
                Ok(meta) => break meta,
                Err(error) => assert!(Instant::now() < end, "{error}"),
            }
            sleep(Duration::from_millis(100)).await;
        };
        let compactor = format!("interval = \"2s\"\n{}", oxia_section(oxia));
        let compactor = Part::new("compactor", "without an address".to_owned(), compactor, stage);
        let gateways: Vec<_> = (0..GATEWAYS).map(gateway).collect();

        let seed = std::env::var("OUROBLOB_UPGRADE_SEED")
            .map_or_else(|_| fastrand::u64(..), |seed| seed.parse().expect("a number"));
        eprintln!("the seed is {seed}, but the processes go their own ways");
        let addresses = gateways.iter().map(|part| Some(part.address.parse().expect("an address")));
        let clients = S3Clients {
            gateways: RefCell::new(addresses.collect()),
            bucket: format!("upgrade-{seed}"),
            access_key: ACCESS_KEY.to_owned(),
            secret_key: SECRET_KEY.to_owned(),
            tls: None,
            random: RefCell::new(fastrand::Rng::with_seed(seed)),
            versions: RefCell::default(),
            answers: RefCell::default(),
            has_tags: false,
        };
        let workload = Workload::new(clients, "");
        let cluster = Self { nodes, compactor, gateways, meta, workload, oxia: oxia.to_owned(), dir };
        cluster.until_ready().await;
        let clients = cluster.workload.target();
        let made = clients.send(0, "PUT", "", &[], &[], Vec::new()).await;
        assert!(made.is_some_and(|made| made.status == 200), "no bucket can be made");
        for index in 0..KEPT {
            let gateway = (index % GATEWAYS as u64) as usize;
            cluster.keep(gateway, index).await;
        }
        Some(cluster)
    }

    /// Writes one of the objects that must stay.
    async fn keep(&self, gateway: usize, index: u64) {
        let clients = self.workload.target();
        let end = Instant::now() + PATIENCE;
        let name = format!("kept/{index:03}");
        while clients.write(gateway, &name, FIRST_KEPT + index, Condition::None).await != Some(Answer::Done) {
            assert!(Instant::now() < end, "{name} can't be written");
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Reads all objects that must stay through each gateway, and lists them.
    async fn check_kept(&self) {
        let clients = self.workload.target();
        let end = Instant::now() + PATIENCE;
        for gateway in 0..GATEWAYS {
            for index in 0..KEPT {
                let name = format!("kept/{index:03}");
                loop {
                    match clients.read(gateway, &name).await {
                        Answer::Found(Some(version)) if version == FIRST_KEPT + index => break,
                        Answer::Unknown if Instant::now() < end => sleep(Duration::from_millis(100)).await,
                        wrong => panic!("{name} through gateway {gateway}: {wrong:?}"),
                    }
                }
            }
            let listed = loop {
                match clients.list(gateway, "kept/").await {
                    Some(listed) => break listed,
                    None => assert!(Instant::now() < end, "gateway {gateway} can't list objects"),
                }
                sleep(Duration::from_millis(100)).await;
            };
            let expected: Vec<_> = (FIRST_KEPT..FIRST_KEPT + KEPT).collect();
            assert_eq!(listed.into_values().collect::<Vec<_>>(), expected);
        }
        eprintln!("all {KEPT} old objects are there through all gateways");
    }

    /// Waits until all nodes take data, and all gateways answer.
    async fn until_ready(&self) {
        let end = Instant::now() + PATIENCE;
        loop {
            let nodes = self.meta.node_list().await.expect("Oxia works");
            let is_ready = |node: &&ouroblob_meta::Node| {
                // Not the last process with this id
                let has_address = |part: &Part| part.address == node.record.data_address;
                self.nodes.iter().any(has_address)
                    && node.stats.is_some_and(|stats| stats.ssd.writable + stats.hdd.writable > 0)
            };
            if nodes.iter().filter(is_ready).count() == NODES {
                break;
            }
            if Instant::now() >= end {
                for part in self.all() {
                    let (news, address) = (part.process.borrow().news(), &part.address);
                    eprintln!("--- {} {address} {:?}\n{news}", part.what, part.stage.get());
                }
                panic!("not all nodes take data: {nodes:?}");
            }
            sleep(Duration::from_millis(100)).await;
        }
        for gateway in 0..GATEWAYS {
            while self.workload.target().send(gateway, "GET", "", &[], &[], Vec::new()).await.is_none() {
                assert!(Instant::now() < end, "gateway {gateway} doesn't answer");
                sleep(Duration::from_millis(100)).await;
            }
        }
    }

    /// Replaces parts, one after the other, as Kubernetes does.
    async fn replace<'a>(&'a self, parts: impl IntoIterator<Item = &'a Part>, stage: Stage) {
        for part in parts {
            part.replace(Signal::TERM, stage).await;
            self.until_ready().await;
            // Others hear of it a moment later
            sleep(Duration::from_secs(3)).await;
        }
    }

    /// Writes an object that is old, and has these headers. Its name tells who has written it.
    async fn write_old(&self, name: &str, headers: &[(&str, String)]) {
        let clients = self.workload.target();
        let end = Instant::now() + PATIENCE;
        let put = async || clients.send(0, "PUT", name, &[], headers, b"old".to_vec()).await;
        while put().await.is_none_or(|put| put.status != 200) {
            assert!(Instant::now() < end, "{name} can't be written");
            sleep(Duration::from_millis(100)).await;
        }
        // Its last copy may have come just then, which changes the record
        while aging::make_old(&self.meta, &["object"], name).await == 0 {
            assert!(Instant::now() < end, "{name} can't be made old");
        }
    }

    /// Asks for something about the bucket, with this in the query, until there is an answer
    /// that isn't about a failure. Returns the status and all names in it.
    async fn ask(&self, method: &str, query: (&str, &str), body: &str) -> (u16, Vec<String>) {
        let end = Instant::now() + PATIENCE;
        loop {
            let sent = self.workload.target().send(1, method, "", &[query], &[], body.into()).await;
            if let Some(sent) = sent.filter(|sent| sent.status != 500 && sent.status != 503) {
                return (sent.status, sent.texts("Key"));
            }
            assert!(Instant::now() < end, "{method} {query:?} doesn't work");
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Starts the compactor again, and waits until it has looked at all objects.
    async fn compactor_looks(&self) {
        let start = now_ms();
        self.compactor.replace(Signal::TERM, self.compactor.stage.get()).await;
        let end = Instant::now() + 2 * PATIENCE;
        while self
            .meta
            .compactor_stats()
            .await
            .expect("Oxia works")
            .is_none_or(|stats| stats.checked_ms <= start)
        {
            assert!(Instant::now() < end, "the compactor doesn't look at all objects");
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Sends a request about an object until there is an answer that isn't about a failure.
    async fn request(
        &self,
        gateway: usize,
        (method, name): (&str, &str),
        query: &[(&str, &str)],
        headers: &[(&str, String)],
        body: &[u8],
    ) -> Response {
        let end = Instant::now() + PATIENCE;
        loop {
            let sent =
                self.workload.target().send(gateway, method, name, query, headers, body.to_vec()).await;
            if let Some(sent) = sent.filter(|sent| sent.status != 500 && sent.status != 503) {
                return sent;
            }
            assert!(Instant::now() < end, "{method} {name:?} {query:?} doesn't work");
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Begins an upload in parts at one gateway, and completes it at the other. Then that object is
    /// replaced at the first one, and deleted at the second. Each sees what the other has done.
    async fn share_uploads(&self, one: usize, other: usize) {
        let name = format!("shared-{one}-{other}");
        let request = async |gateway, method, query: &[(&str, &str)], body: &[u8]| {
            let answer = self.request(gateway, (method, &name), query, &[], body).await;
            assert!(answer.status < 300, "{method} {query:?} through {gateway}: {}", answer.status);
            answer
        };
        let tags = [("x-amz-tagging", "from=one".to_owned())];
        let begun = self.request(one, ("POST", &name), &[("uploads", "")], &tags, &[]).await;
        let id = begun.texts("UploadId").pop().expect("it has begun");
        // All but the last part have at least 5 MiB
        let (mut sizes, mut parts) = (0, String::new());
        for (number, gateway, size) in [("1", one, 5 << 20), ("2", other, (5 << 20) + 1), ("3", one, 7)] {
            let body = vec![number.as_bytes()[0]; size];
            request(gateway, "PUT", &[("partNumber", number), ("uploadId", &id)], &body).await;
            sizes += size;
        }
        let listed = request(other, "GET", &[("uploadId", &id)], &[]).await;
        for (number, etag) in listed.texts("PartNumber").iter().zip(listed.texts("ETag")) {
            parts += &format!("<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag></Part>");
        }
        let body = format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>");
        let made = request(other, "POST", &[("uploadId", &id)], body.as_bytes()).await.texts("ETag");
        assert!(made[0].contains("-3"), "{made:?}");

        for gateway in [one, other] {
            let listed = self.request(gateway, ("GET", ""), &[("prefix", &name)], &[], &[]).await;
            assert_eq!((listed.texts("Size"), listed.texts("ETag")), (vec![sizes.to_string()], made.clone()));
            let tagged = request(gateway, "GET", &[("tagging", "")], &[]).await;
            assert_eq!(
                (tagged.texts("Key"), tagged.texts("Value")),
                (vec!["from".into()], vec!["one".into()])
            );
        }
        let clients = self.workload.target();
        let version = FIRST_KEPT * 3 + (10 * one + other) as u64;
        let end = Instant::now() + PATIENCE;
        while clients.write(one, &name, version, Condition::None).await != Some(Answer::Done) {
            assert!(Instant::now() < end, "{name} can't be replaced");
        }
        // It may have remembered the last one
        while clients.read(other, &name).await != Answer::Found(Some(version)) {
            assert!(Instant::now() < end, "{name} is an old one");
            sleep(Duration::from_millis(100)).await;
        }
        request(other, "DELETE", &[], &[]).await;
        while clients.read(one, &name).await != Answer::Found(None) {
            assert!(Instant::now() < end, "{name} is still there");
            sleep(Duration::from_millis(100)).await;
        }
        eprintln!("an upload begun at gateway {one} was completed at {other}");
    }

    /// Whether the store has a key that starts like that, and doesn't belong there before
    /// `finish-upgrade`.
    async fn has(&self, start: &str) -> bool {
        let end = format!("{start}\u{10ffff}");
        !self.meta.record_scan(start, &end, 1).await.expect("Oxia works").is_empty()
    }

    /// Checks that nothing is there yet that an older version doesn't know.
    async fn is_still_old(&self) {
        assert_eq!(self.meta.config_get(CLUSTER_FORMAT).await.expect("Oxia works"), OLD_FORMAT);
        assert!(!self.has(EVEN_GUARDS).await && !self.has("namespace:").await);
    }

    /// Stops a compactor of this version in the middle of a daily check, at the values of
    /// programs, and has the older one go on. It must come to its end.
    async fn go_back_during_a_check(&self) {
        self.compactor.process.borrow().signal(Signal::TERM);
        self.compactor.process.borrow_mut().exit();
        // A cluster has to have many objects until a round ends there
        let catalog = OxiaCatalog::new(self.meta.clone());
        let check = RunningCheck { began_ms: now_ms(), next: Some("value:".into()), shelves: [].into() };
        catalog.check_save(&check).await.expect("Oxia works");
        self.compactor.stage.set(Stage::Old);
        *self.compactor.process.borrow_mut() =
            Part::start(self.compactor.what, &self.compactor.config, Stage::Old);
        let end = Instant::now() + PATIENCE;
        while catalog.check_running().await.expect("Oxia works").is_some() {
            assert!(Instant::now() < end, "the check doesn't end");
            sleep(Duration::from_millis(100)).await;
        }
        for program in [old_program(), program()] {
            assert!(run(program, "check", &self.oxia_config()).0, "there are bad copies");
        }
        eprintln!("the older compactor has ended the check");
    }

    fn all(&self) -> impl Iterator<Item = &Part> {
        self.nodes.iter().chain([&self.compactor]).chain(&self.gateways)
    }

    /// Does that while clients use the cluster, and checks each answer.
    async fn under_load(&self, steps: impl Future<Output = ()>) {
        let is_over = Cell::new(false);
        let steps = async {
            steps.await;
            is_over.set(true);
        };
        let clients = self.workload.target();
        let load = async {
            let round = Round {
                gateways: GATEWAYS,
                clients: 8,
                requests: 60,
                objects: 6,
                is_mixed: false,
                pause: Duration::from_millis(300),
                patience: Duration::from_secs(120),
            };
            let mut answers = 0;
            while !is_over.get() {
                let events = self.workload.round(round, async {}).await;
                // Another gateway can be late, but not later than that
                check(&events, Duration::from_secs(11)).unwrap_or_else(|wrong| panic!("{wrong}"));
                answers += events.len();
            }
            eprintln!("{answers} answers under load, all right");
        };
        // A client that asks another gateway when one fails
        let steady = async {
            let (mut longest, mut gap) = (Duration::ZERO, Instant::now());
            let mut version = FIRST_KEPT * 2;
            while !is_over.get() {
                version += 1;
                let gateway = clients.below(GATEWAYS as u64) as usize;
                let start = Instant::now();
                let written = clients.write(gateway, "steady", version, Condition::None).await;
                let took = start.elapsed();
                let index = clients.below(KEPT);
                let read = clients.read(gateway, &format!("kept/{index:03}")).await;
                assert!(
                    matches!(read, Answer::Unknown) || read == Answer::Found(Some(FIRST_KEPT + index)),
                    "{read:?}"
                );
                if start.elapsed() > SLOW {
                    let (all, stage) = (start.elapsed(), self.gateways[gateway].stage.get());
                    eprintln!(
                        "slow: a write took {took:?} ({written:?}), and a read {:?} ({read:?}), through gateway {gateway}, \
                         {stage:?}",
                        all - took
                    );
                    for answer in clients
                        .answers
                        .borrow()
                        .iter()
                        .filter(|answer| answer.contains("steady"))
                        .rev()
                        .take(8)
                    {
                        eprintln!("    {answer}");
                    }
                }
                if written == Some(Answer::Done) && read != Answer::Unknown {
                    longest = longest.max(gap.elapsed());
                    gap = Instant::now();
                }
                sleep(Duration::from_millis(50)).await;
            }
            let longest = longest.max(gap.elapsed());
            eprintln!("nothing worked for {longest:?} at most");
            assert!(longest < LONGEST_GAP, "the cluster has stopped for {longest:?}");
        };
        join3(steps, load, steady).await;
    }

    /// Waits until the compactor has written so many guards whose keys start like that, and all of them
    /// are confirmed.
    async fn until_guarded(&self, start: &str, count: usize) {
        let (end, last) = (Instant::now() + 2 * PATIENCE, format!("{start}\u{10ffff}"));
        loop {
            let guards = self.meta.record_scan(start, &last, usize::MAX).await.expect("Oxia works");
            let confirmed = guards.iter().filter(|guard| !guard.value.is_empty()).count();
            if confirmed == count {
                eprintln!("all {confirmed} guards {start:?} are confirmed");
                return;
            }
            assert!(Instant::now() < end, "{} guards, and {confirmed} are confirmed", guards.len());
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Gives a node one more disk, and waits until that has a number and takes data.
    async fn add_disk(&self, node: usize, name: &str) {
        let numbers = async || {
            let shelves = self.meta.shelf_records().await.expect("Oxia works");
            assert!(shelves.damaged.is_empty(), "{:?}", shelves.damaged);
            shelves.found.iter().map(|(shelf, _)| shelf.id.get()).collect::<Vec<_>>()
        };
        let before = numbers().await;
        fs::create_dir_all(self.dir.path().join(format!("node{node}/{name}"))).expect("creates it");
        let part = &self.nodes[node - 1];
        part.replace(Signal::TERM, part.stage.get()).await;
        let end = Instant::now() + PATIENCE;
        let new = loop {
            let mut now = numbers().await;
            now.retain(|number| !before.contains(number));
            if let [new] = now[..] {
                break new;
            }
            assert!(now.is_empty() && Instant::now() < end, "{now:?} instead of one new shelf");
            sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(Some(new), before.iter().max().map(|last| last + 1), "after {before:?}");
        self.until_ready().await;
        let takes_data = async || {
            let mut nodes = self.meta.node_list().await.expect("Oxia works").into_iter();
            let node = nodes.find(|found| found.id.get() == node as u64);
            let stats = node.and_then(|node| node.stats);
            stats.is_some_and(|stats| stats.ssd.writable + stats.hdd.writable == 2)
        };
        while !takes_data().await {
            assert!(Instant::now() < end, "shelf {new} takes no data");
            sleep(Duration::from_millis(100)).await;
        }
        eprintln!("{name} of node {node} is shelf {new}");
    }

    /// Returns the size of all volumes on the disks, but for the trash.
    fn stored_bytes(&self) -> u64 {
        let disks = (1..=NODES)
            .flat_map(|id| fs::read_dir(self.dir.path().join(format!("node{id}"))).expect("lists it"));
        let volumes = disks.map(|disk| disk.expect("reads it").path().join("volumes"));
        // The node may move one to the trash meanwhile
        let files = volumes.filter_map(|dir| fs::read_dir(dir).ok()).flatten();
        files.filter_map(|file| Some(file.ok()?.metadata().ok()?.len())).sum()
    }

    /// Deletes all but the objects that must stay, and waits until their space is free. This has
    /// its own compactor, as that of the program would wait for a day.
    async fn free_space(&self) {
        let end = Instant::now() + 3 * PATIENCE;
        loop {
            let mut names = self.ask("GET", ("max-keys", "1000"), "").await.1;
            names.retain(|name| !name.starts_with("kept/"));
            if names.is_empty() {
                break;
            }
            for name in names {
                assert!(Instant::now() < end, "{name} can't be deleted");
                self.workload.target().send(0, "DELETE", &name, &[], &[], Vec::new()).await;
            }
        }
        let logs = self.compactor.process.borrow().news();
        assert!(!logs.contains("nothing is deleted for now"), "{logs}");
        self.compactor.process.borrow().signal(Signal::TERM);
        self.compactor.process.borrow_mut().exit();
        // A node closes its volumes when it stops
        self.replace(&self.nodes, Stage::New).await;
        let before = self.stored_bytes();

        let second = Duration::from_secs(1);
        let options = CompactorOptions {
            max_write_time: 5 * second,
            min_age: 10 * second,
            delete_delay: second,
            look_again: second,
            repair_interval: second,
            repair_after: 3 * second,
            settle_time: 3 * second,
            max_rate: 10 << 30,
            repair_rate: 10 << 30,
            ..CompactorOptions::default()
        };
        sleep(options.min_age).await;
        let trust = Trust::new(Secrets { secret: Some(SECRET.to_owned()), ..Secrets::default() });
        let nodes = GrpcNodes::new(self.meta.clone()).with_trust(trust);
        let catalog = OxiaCatalog::new(self.meta.clone());
        let compactor =
            Compactor::new(catalog, self.meta.clone(), nodes, options).expect("the times are right");
        // The objects that stay have three copies, in volumes of which up to half isn't used
        while self.stored_bytes() > before / 2 {
            assert!(Instant::now() < end, "{} of {before} bytes are left", self.stored_bytes());
            eprintln!("{}", compactor.round().await.expect("Oxia works"));
            sleep(second / 2).await;
        }
        eprintln!("{} MiB instead of {} MiB", self.stored_bytes() >> 20, before >> 20);
        self.check_kept().await;
    }

    /// Returns a config file with only how to reach Oxia, which some commands need.
    fn oxia_config(&self) -> PathBuf {
        let config = self.dir.path().join("oxia.toml");
        fs::write(&config, oxia_section(&self.oxia)).expect("writes it");
        config
    }

    /// Runs `finish-upgrade` of this version. Returns whether that works, and what it says.
    fn finish(&self) -> (bool, String) {
        run(program(), "finish-upgrade", &self.oxia_config())
    }

    /// Ends an upgrade when all parts run this version: the format goes up, and no old program can be
    /// a part of the cluster from then on. An old compactor that waits never gets its turn.
    async fn finish_upgrade(&self) {
        let spare =
            Part::new("compactor", "that waits".to_owned(), self.compactor.config.clone(), Stage::Old);
        spare.until_it_says("wait to be the compactor").await;
        self.compactor.process.borrow().news();
        self.under_load(async {
            // It looks like a success, but changes nothing
            let (_, told) = run(old_program(), "finish-upgrade", &self.oxia_config());
            assert!(told.contains("nothing to do: the cluster has format 2"), "{told}");
            self.is_still_old().await;
            // The compactor is killed while it writes its new guards, and the command still waits for it
            let mut finish = program();
            finish
                .arg("finish-upgrade")
                .arg(self.oxia_config())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let mut finish = finish.spawn().expect("runs");
            let end = Instant::now() + PATIENCE;
            while !self.has(EVEN_GUARDS).await {
                assert!(Instant::now() < end, "the compactor writes no new guards");
            }
            self.compactor.process.borrow().signal(Signal::KILL);
            self.compactor.process.borrow_mut().exit();
            let last = format!("{EVEN_GUARDS}\u{10ffff}");
            let guards = self.meta.record_scan(EVEN_GUARDS, &last, usize::MAX).await.expect("Oxia works");
            let confirmed = guards.iter().filter(|guard| !guard.value.is_empty()).count();
            eprintln!(
                "the compactor is killed with {} new guards, of which {confirmed} are confirmed",
                guards.len()
            );
            while finish.try_wait().expect("its status").is_none() {
                sleep(Duration::from_millis(20)).await;
            }
            let finish = finish.wait_with_output().expect("its output");
            let told = String::from_utf8([finish.stdout, finish.stderr].concat()).expect("text");
            eprintln!("finish-upgrade: {told}");
            assert!(finish.status.success() && told.contains("has format 3 now"), "{told}");
            // Until Oxia has noticed that, and the old one has asked again
            sleep(Duration::from_secs(25)).await;
            let logs = spare.process.borrow().news();
            assert!(!logs.contains("this is the compactor now"), "{logs}");
            assert!(spare.process.borrow_mut().runs());
            let new = Part::start(self.compactor.what, &self.compactor.config, Stage::New);
            *self.compactor.process.borrow_mut() = new;
            self.compactor.until_it_says("this is the compactor now").await;
            assert!(self.finish().1.contains("nothing to do"));
        })
        .await;
        self.until_guarded(EVEN_GUARDS, guard_keys().len()).await;
        let logs = spare.process.borrow().news();
        assert!(!logs.contains("this is the compactor now"), "{logs}");
        self.check_kept().await;

        for what in ["node", "gateway", "compactor"] {
            let part = self.all().find(|part| part.what == what).expect("there is one");
            // One more, which takes nothing from the others
            let config = part.config.replace("id = 1\n", "id = 99\n").replace(&part.address, &free_address());
            let config = Part::config(&config, Stage::Old);
            let mut late = Process::run(old_program(), what, &config);
            late.wait_for("the cluster needs a newer version of ouroblob");
            assert!(!late.exit().success(), "{what}");
        }
        // The new names of the gateway, which only the new version knows
        let part = &self.gateways[0];
        let config = part.config.replace("gateway", "s3").replace(&part.address, &free_address());
        let config = Part::config(&config, Stage::New);
        Process::run(program(), "s3", &config).wait_for("the gateway runs");
        for what in ["s3", "gateway"] {
            assert!(!Process::run(old_program(), what, &config).exit().success(), "{what}");
        }
    }
}

fn has_old_program() -> bool {
    let has = std::env::var_os("OUROBLOB_OLD").is_some_and(|path| Path::new(&path).exists());
    if !has {
        eprintln!("skipped: `OUROBLOB_OLD` is the path of an older program");
    }
    has
}

/// The order that the guide says: those that others ask come first.
#[compio::test]
#[ignore = "it needs an older program: `just upgrade-test`"]
async fn test_an_upgrade_without_a_stop() {
    if !has_old_program() {
        return;
    }
    let Some(cluster) = Cluster::start(Stage::Old, ouroblob_test_oxia::address()).await else { return };
    cluster.check_kept().await;
    // Rules that delete old objects go on, whoever works
    let rule = "<LifecycleConfiguration><Rule><ID>a</ID><Status>Enabled</Status><Filter><Prefix>ancient-\
                </Prefix></Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>";
    assert_eq!(cluster.ask("PUT", ("lifecycle", ""), rule).await.0, 200);
    let ancient = async |name: &str| {
        cluster.write_old(name, &[]).await;
        cluster.compactor_looks().await;
        let left = cluster.ask("GET", ("prefix", "ancient-"), "").await.1;
        assert!(left.is_empty(), "{left:?} are three days old");
    };
    ancient("ancient-with-old").await;
    cluster
        .under_load(async {
            cluster.replace(&cluster.nodes[..1], Stage::New).await;
            let (is_done, told) = cluster.finish();
            assert!(
                !is_done && told.contains("node 2 with version 0.2.0") && told.contains("the compactor"),
                "{told}"
            );
            cluster.replace(&cluster.nodes[1..], Stage::New).await;
            let (is_done, told) = cluster.finish();
            assert!(!is_done && told.contains("the compactor") && !told.contains("node "), "{told}");
            cluster.is_still_old().await;
        })
        .await;
    ancient("ancient-between").await;
    cluster
        .under_load(async {
            cluster.replace([&cluster.compactor], Stage::New).await;
            cluster.replace(&cluster.gateways, Stage::New).await;
        })
        .await;
    cluster.check_kept().await;
    cluster.until_guarded(GUARDS, GUARD_COUNT).await;
    ancient("ancient-with-new").await;
    cluster.is_still_old().await;

    cluster.finish_upgrade().await;
    ancient("ancient-at-last").await;
    cluster.add_disk(1, "disk2").await;
    cluster.free_space().await;
}

/// It stays halfway for a while, where parts also crash, and goes back. Then it is done in the
/// other order, which must lose nothing either.
#[compio::test]
#[ignore = "it needs an older program: `just upgrade-test`"]
async fn test_an_upgrade_that_stops_halfway() {
    if !has_old_program() {
        return;
    }
    let Some(cluster) = Cluster::start(Stage::Old, ouroblob_test_oxia::address()).await else { return };
    let half = || cluster.nodes[..2].iter().chain(&cluster.gateways[..1]);
    cluster
        .under_load(async {
            cluster.replace(half(), Stage::New).await;
            for (one, other) in [(0, 1), (1, 0)] {
                cluster.share_uploads(one, other).await;
            }
            // A new compactor works beside old nodes, and an old one goes on where it was
            cluster.replace([&cluster.compactor], Stage::New).await;
            cluster.compactor_looks().await;
            cluster.until_guarded(GUARDS, GUARD_COUNT).await;
            assert!(run(program(), "status", &cluster.oxia_config()).0);
            cluster.go_back_during_a_check().await;
            cluster.compactor_looks().await;
            cluster.add_disk(4, "disk2").await;
            for _ in 0..KILLS {
                let all: Vec<_> = cluster.all().collect();
                let part = all[cluster.workload.target().below(all.len() as u64) as usize];
                part.replace(Signal::KILL, part.stage.get()).await;
                cluster.until_ready().await;
                sleep(Duration::from_secs(3)).await;
            }
        })
        .await;
    cluster.check_kept().await;
    cluster.is_still_old().await;
    // What the new ones have written must be fine for the old ones
    for index in 0..KEPT / 4 {
        cluster.keep(0, index).await;
    }
    cluster.under_load(cluster.replace(half(), Stage::Old)).await;
    cluster.check_kept().await;
    cluster
        .under_load(async {
            cluster.replace(&cluster.gateways, Stage::New).await;
            cluster.replace([&cluster.compactor], Stage::New).await;
            cluster.replace(&cluster.nodes, Stage::New).await;
        })
        .await;
    cluster.check_kept().await;
    cluster.finish_upgrade().await;
    cluster.add_disk(1, "disk2").await;
    cluster.free_space().await;
}

/// They can't connect before that, and leave nothing in the state of the cluster.
#[compio::test]
#[ignore = "it needs an older program: `just upgrade-test`"]
async fn test_programs_with_keys_wait_until_an_upgrade_is_finished() {
    if !has_old_program() {
        return;
    }
    let oxia = ouroblob_test_oxia::users_address();
    let Some(cluster) = Cluster::start(Stage::Old, oxia).await else { return };
    let builder = || Ouroblob::builder().cluster("default").namespace("users");
    let refused = async || {
        let answer = builder().connect(oxia).await;
        let Err(ouroblob::Error::NotSupported(reason)) = &answer else { panic!("{answer:?}") };
        assert!(reason.contains("finish-upgrade"), "{reason}");
        cluster.is_still_old().await;
    };
    refused().await;
    cluster.replace(cluster.all(), Stage::New).await;
    refused().await;
    let (is_done, told) = cluster.finish();
    assert!(is_done && told.contains("has format 3 now"), "{told}");

    let ouroblob = builder().connect(oxia).await.expect("connects");
    // In the record of its key, and in chunks
    for size in [5, 9 << 20] {
        let value = vec![7; size];
        ouroblob.put("a", value.clone()).await.expect("stores it");
        let found = ouroblob.get("a").await.expect("asks for it").expect("it is there");
        assert!(found.value.bytes().await.expect("reads it") == value, "{size}");
    }
    ouroblob.delete("a").await.expect("deletes it");
    assert!(ouroblob.get("a").await.expect("asks for it").is_none());
    ouroblob.close().await.expect("closes it");
    cluster.check_kept().await;
}

/// 0.1.0 may still run in such a cluster, which this version doesn't know.
#[compio::test]
async fn test_nothing_starts_in_a_cluster_that_has_skipped_a_version() {
    let oxia = ouroblob_test_oxia::natural_address();
    let options = OxiaOptions { namespace: "default".to_owned(), ..OxiaOptions::new(oxia) };
    let meta = OxiaMeta::connect_or_create(options).await.expect("connects");
    meta.config_set(CLUSTER_FORMAT, 1).await.expect("Oxia works");
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
    fs::create_dir_all(dir.path().join("disk1")).expect("creates it");
    let configs = [
        (
            "node",
            format!(
                "id = 1\ndir = {:?}\nallow_unmounted = true\n{}[server]\nlisten = \"{}\"\n",
                dir.path(),
                oxia_section(oxia),
                free_address()
            ),
        ),
        (
            "gateway",
            format!(
                "{}[gateway]\nlisten = \"{}\"\n[[gateway.keys]]\naccess_key = \"a\"\nsecret_key = \"b\"\n",
                oxia_section(oxia),
                free_address()
            ),
        ),
        ("compactor", oxia_section(oxia)),
        ("finish-upgrade", oxia_section(oxia)),
    ];
    for (what, config) in configs {
        let config = if what == "finish-upgrade" { config } else { Part::config(&config, Stage::New) };
        let mut process = Process::run(program(), what, &config);
        process.wait_for("the upgrade of the cluster to 0.2.0 isn't finished");
        assert!(!process.exit().success(), "{what}");
    }
    assert_eq!(meta.config_get(CLUSTER_FORMAT).await.expect("Oxia works"), 1);
}

/// Whether a node talks to those without TLS.
fn is_open(node: &Part) -> bool {
    let mut stream = TcpStream::connect(&node.address).expect("connects");
    stream.set_read_timeout(Some(PATIENCE)).expect("sets it");
    // How each client of HTTP/2 begins, with empty settings
    stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0").expect("sends it");
    let mut answer = [0; 4];
    // The settings of the node, and not an alert of TLS
    stream.read_exact(&mut answer).is_ok() && answer[3] == 4
}

/// All parts have this version. Clients never notice that it happens.
#[compio::test]
async fn test_a_cluster_gets_tls_without_a_stop() {
    let Some(cluster) = Cluster::start(Stage::New, ouroblob_test_oxia::address()).await else { return };
    cluster
        .under_load(async {
            for stage in [Stage::AcceptBoth, Stage::Use, Stage::Only] {
                cluster.replace(cluster.all(), stage).await;
                let is_open = cluster.nodes.iter().all(is_open);
                assert_eq!(is_open, stage != Stage::Only, "{stage:?}");
            }
        })
        .await;
    cluster.check_kept().await;
}
