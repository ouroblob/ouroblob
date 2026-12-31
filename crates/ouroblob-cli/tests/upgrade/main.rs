//! A cluster that goes from an older version to this one while clients use it: real processes,
//! and a real Oxia. All that the clients were told must be true, and nothing may be lost.
//!
//! `just upgrade-test` runs each test with an older version by itself: they raise the format of their Oxia, and nothing
//! old can start with it after that.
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
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::future::join3;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Cluster as _;
use ouroblob_meta::Meta as _;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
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
use ouroblob_test_s3::S3Clients;
use ouroblob_test_s3::SECRET_KEY;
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
/// How long a part may take to stop or to start.
const PATIENCE: Duration = Duration::from_secs(60);
/// How long nothing may work at most while parts are replaced, for a client that asks another
/// gateway when one fails.
const LONGEST_GAP: Duration = Duration::from_secs(15);
const SECRET: &str = "the secret of a cluster for tests";

/// Which program a part runs, and what it is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Old,
    /// The new one. It has the secret, and trusts those that don't.
    Mixed,
    /// It trusts only those with the secret.
    New,
    /// Like that, on its way to TLS: it lets in those with it, too.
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
        match stage {
            Stage::Old => config.to_owned(),
            Stage::Mixed => {
                format!("{config}[cluster]\nsecret = \"{SECRET}\"\ninsecure_internal = true\n")
            }
            Stage::New => format!("{config}[cluster]\nsecret = \"{SECRET}\"\n"),
            _ => {
                let step = match stage {
                    Stage::AcceptBoth => "step = \"accept-both\"\n",
                    Stage::Use => "step = \"use\"\n",
                    _ => "",
                };
                format!("{}{}{step}", Self::config(config, Stage::New), certificates())
            }
        }
    }

    /// Ends it with a signal, and starts what it should be then.
    async fn replace(&self, signal: Signal, stage: Stage) {
        self.process.borrow().signal(signal);
        let end = Instant::now() + PATIENCE;
        while self.process.borrow_mut().runs() {
            assert!(Instant::now() < end, "{} doesn't stop", self.what);
            sleep(Duration::from_millis(20)).await;
        }
        eprintln!("{} {}: {:?} -> {stage:?}", self.what, self.address, self.stage.get());
        self.stage.set(stage);
        *self.process.borrow_mut() = Self::start(self.what, &self.config, stage);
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

fn oxia_section() -> String {
    format!("[oxia]\naddress = \"{}\"\nnamespace = \"default\"\n", ouroblob_test_oxia::address())
}

struct Cluster {
    nodes: Vec<Part>,
    compactor: Part,
    gateways: Vec<Part>,
    meta: OxiaMeta,
    workload: Workload<S3Clients>,
    dir: TempDir,
}

impl Cluster {
    /// Starts one whose parts all are at that stage, with some objects in it. Nothing if the file system can't
    /// stand for disks, as in some containers.
    async fn start(stage: Stage) -> Option<Self> {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
        if let Err(error) = FileSystem::disk(&Directory::open(dir.path()).await.expect("opens it")).await {
            eprintln!("skipped: {error}");
            return None;
        }
        let oxia = OxiaOptions {
            namespace: "default".to_owned(),
            ..OxiaOptions::new(ouroblob_test_oxia::address())
        };
        // Whoever connects first says which format a new cluster has, and this is a new version
        let meta = OxiaMeta::connect_or_create(oxia).await.expect("connects");
        if stage == Stage::Old {
            meta.config_set(CLUSTER_FORMAT, 1).await.expect("Oxia works");
        }
        let node = |id: usize| {
            let shelves = dir.path().join(format!("node{id}"));
            fs::create_dir_all(shelves.join("disk1")).expect("creates it");
            let (address, internal) = (free_address(), free_address());
            let config = format!(
                "id = {id}\ndir = {shelves:?}\nallow_unmounted = true\n{}[server]\nlisten = \"{address}\"\n\
                 internal_listen = \"{internal}\"\nslots = 2\n",
                oxia_section()
            );
            Part::new("node", address, config, stage)
        };
        let gateway = |_| {
            let address = free_address();
            let config = format!(
                "{}[gateway]\nlisten = \"{address}\"\nthreads = 2\n\
                 [[gateway.keys]]\naccess_key = \"{ACCESS_KEY}\"\nsecret_key = \"{SECRET_KEY}\"\n",
                oxia_section()
            );
            Part::new("gateway", address, config, stage)
        };
        let nodes: Vec<_> = (1..=NODES).map(node).collect();
        let compactor = format!("interval = \"2s\"\n{}", oxia_section());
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
        let cluster = Self { nodes, compactor, gateways, meta, workload: Workload::new(clients, ""), dir };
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
                let written = clients.write(gateway, "steady", version, Condition::None).await;
                let index = clients.below(KEPT);
                let read = clients.read(gateway, &format!("kept/{index:03}")).await;
                assert!(
                    matches!(read, Answer::Unknown) || read == Answer::Found(Some(FIRST_KEPT + index)),
                    "{read:?}"
                );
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

    /// Runs `finish-upgrade` of this version. Returns whether that works, and what it says.
    fn finish(&self) -> (bool, String) {
        let config = self.dir.path().join("oxia.toml");
        fs::write(&config, oxia_section()).expect("writes it");
        let output = program().arg("finish-upgrade").arg(&config).output().expect("runs");
        let told = String::from_utf8([output.stdout, output.stderr].concat()).expect("text");
        eprintln!("finish-upgrade: {told}");
        (output.status.success(), told)
    }

    /// Ends an upgrade when all parts run this version: only those with the secret are trusted,
    /// and then the format goes up. No old program can be a part of the cluster from then on.
    async fn finish_upgrade(&self) {
        self.under_load(async {
            // They need no restart for that
            for part in self.all() {
                part.process.borrow().rewrite(&Part::config(&part.config, Stage::New));
                part.stage.set(Stage::New);
                part.process.borrow().signal(Signal::HUP);
            }
            sleep(Duration::from_secs(3)).await;
            let (is_done, told) = self.finish();
            assert!(is_done && told.contains("has format 3 now"), "{told}");
            assert!(self.finish().1.contains("nothing to do"));
            sleep(Duration::from_secs(3)).await;
        })
        .await;
        self.check_kept().await;
        for what in ["node", "gateway", "compactor"] {
            let part = self.all().find(|part| part.what == what).expect("there is one");
            // One more, which takes nothing from the others
            let config = part.config.replace("id = 1\n", "id = 99\n").replace(&part.address, &free_address());
            let mut late = Process::run(old_program(), what, &config);
            late.wait_for("the cluster needs a newer version of ouroblob");
            assert!(!late.exit().success(), "{what}");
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
    let Some(cluster) = Cluster::start(Stage::Old).await else { return };
    cluster.check_kept().await;
    cluster.write_old("ancient-by-old", &[]).await;
    cluster
        .under_load(async {
            cluster.replace(&cluster.nodes[..1], Stage::Mixed).await;
            let (is_done, told) = cluster.finish();
            assert!(
                !is_done && told.contains("node 2 with version") && told.contains("the compactor"),
                "{told}"
            );
            cluster.replace(&cluster.nodes[1..], Stage::Mixed).await;
            cluster.replace([&cluster.compactor], Stage::Mixed).await;
            cluster.replace(&cluster.gateways, Stage::Mixed).await;
        })
        .await;
    cluster.check_kept().await;

    // Rules that delete old objects can be set by now, but they must wait: whoever still uses an
    // older gateway could neither see nor remove them
    let rule = "<LifecycleConfiguration><Rule><ID>a</ID><Status>Enabled</Status><Filter><Prefix>ancient-\
                </Prefix></Filter><Expiration><Days>1</Days></Expiration><AbortIncompleteMultipartUpload>\
                <DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule>\
                </LifecycleConfiguration>";
    assert_eq!(cluster.ask("PUT", ("lifecycle", ""), rule).await.0, 200);
    let tags = [("x-amz-tagging", "a=b".to_owned())];
    cluster.write_old("ancient-by-new", &tags).await;
    let clients = cluster.workload.target();
    let start = async |headers: &[(&str, String)]| {
        let end = Instant::now() + PATIENCE;
        loop {
            let query = [("uploads", "")];
            let sent = clients.send(0, "POST", "ancient-upload", &query, headers, Vec::new()).await;
            if let Some(sent) = sent.filter(|sent| sent.status != 500 && sent.status != 503) {
                return sent.status;
            }
            assert!(Instant::now() < end, "no upload can be started");
        }
    };
    assert_eq!(start(&tags).await, 501, "0.1.0 would lose its tags");
    assert_eq!(start(&[]).await, 200);
    assert!(aging::make_old(&cluster.meta, &["upload"], "ancient").await > 0);
    let names = ["ancient-by-new", "ancient-by-old"];
    let left = async || {
        let objects = cluster.ask("GET", ("prefix", "ancient-"), "").await.1;
        // More than one, if the first answer got lost. The clients have left others
        let mut uploads = cluster.ask("GET", ("uploads", ""), "").await.1;
        uploads.retain(|name| name.starts_with("ancient-"));
        uploads.dedup();
        (objects, uploads)
    };
    cluster.compactor_looks().await;
    assert_eq!(left().await, (names.map(str::to_owned).to_vec(), vec!["ancient-upload".to_owned()]));

    cluster.finish_upgrade().await;
    cluster.compactor_looks().await;
    assert_eq!(left().await, (vec![], vec![]), "they are three days old");
    assert_eq!(start(&tags).await, 200, "nobody would lose its tags now");
    cluster.check_kept().await;
}

/// It stays halfway for a while, where parts also crash, and goes back. Then it is done in the
/// other order, which must lose nothing either.
#[compio::test]
#[ignore = "it needs an older program: `just upgrade-test`"]
async fn test_an_upgrade_that_stops_halfway() {
    if !has_old_program() {
        return;
    }
    let Some(cluster) = Cluster::start(Stage::Old).await else { return };
    let half = || cluster.nodes[..2].iter().chain(&cluster.gateways[..1]);
    cluster
        .under_load(async {
            cluster.replace(half(), Stage::Mixed).await;
            for _ in 0..6 {
                let all: Vec<_> = cluster.all().collect();
                let part = all[cluster.workload.target().below(all.len() as u64) as usize];
                part.replace(Signal::KILL, part.stage.get()).await;
                cluster.until_ready().await;
                sleep(Duration::from_secs(3)).await;
            }
        })
        .await;
    cluster.check_kept().await;
    // What the new ones have written must be fine for the old ones
    for index in 0..KEPT / 4 {
        cluster.keep(0, index).await;
    }
    cluster.under_load(cluster.replace(half(), Stage::Old)).await;
    cluster.check_kept().await;
    cluster
        .under_load(async {
            cluster.replace(&cluster.gateways, Stage::Mixed).await;
            cluster.replace([&cluster.compactor], Stage::Mixed).await;
            cluster.replace(&cluster.nodes, Stage::Mixed).await;
        })
        .await;
    cluster.check_kept().await;
    cluster.finish_upgrade().await;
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
    let Some(cluster) = Cluster::start(Stage::New).await else { return };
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
