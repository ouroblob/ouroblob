use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fs;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::future::join;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::Contents;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_compactor::GrpcNodes;
use ouroblob_compactor::Nodes;
use ouroblob_meta::OxiaMeta;
use ouroblob_test_s3::ACCESS_KEY;
use ouroblob_test_s3::Day;
use ouroblob_test_s3::DayOptions;
use ouroblob_test_s3::S3Clients;
use ouroblob_test_s3::SECRET_KEY;
use rustix::process::Signal;
use serde_json::Value;

use crate::aging;
use crate::process::Node;
use crate::process::program;

/// One more than there are copies, so that a lost one can be made again.
const NODES: usize = 4;
const GATEWAYS: usize = 2;
/// What a disk could hold. Its file only takes what is written.
const DISK: &str = "6G";
/// How long something may take that a node, the compactor or the kernel does by itself. The
/// compactor asks twice, 5 minutes apart, whether a volume can't be read.
const PATIENCE: Duration = Duration::from_secs(900);

/// A disk that can fail.
#[derive(Clone, Copy, Debug)]
pub struct Disk {
    /// The node that has it at first.
    pub node: usize,
    /// `ext4` or `xfs`.
    pub kind: &'static str,
}

/// One of each kind, on different nodes.
pub const EACH_KIND: [Disk; 2] = [Disk { node: 1, kind: "ext4" }, Disk { node: 2, kind: "xfs" }];

impl Disk {
    fn name(self) -> String {
        format!("{}-{}", self.node, self.kind)
    }
}

/// A process with its config, and where to ask it how it is.
struct Part {
    config: String,
    metrics: String,
    process: RefCell<Node>,
}

/// A cluster whose nodes have an ext4 and an xfs disk each. One more has none.
pub struct Scene {
    // They end before the disks go away
    nodes: Vec<Part>,
    compactor: RefCell<Option<Node>>,
    _gateways: Vec<Node>,
    pub clients: S3Clients,
    meta: OxiaMeta,
    disks: Disks,
}

/// The folder with all disks, which goes away with them.
struct Disks(PathBuf);

impl Disks {
    /// Returns whether the script says yes.
    fn try_run(&self, command: &[&str]) -> bool {
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/disks/disk.sh");
        Command::new(script).arg(&self.0).args(command).status().expect("runs the script").success()
    }

    fn run(&self, command: &[&str]) {
        eprintln!("disk.sh {}", command.join(" "));
        assert!(self.try_run(command), "disk.sh {command:?} has failed");
    }
}

impl Drop for Disks {
    fn drop(&mut self) {
        if !self.try_run(&["clean-up"]) {
            eprintln!("some disks are left: `just disk-test` removes them at its end");
        }
    }
}

/// Returns an address that nobody listens on.
fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.2:0").expect("a free port");
    listener.local_addr().expect("its address").to_string()
}

/// Waits until something is so.
pub async fn until(what: &str, mut is_so: impl AsyncFnMut() -> bool) {
    eprintln!("waits until {what}");
    let end = Instant::now() + PATIENCE;
    while !is_so().await {
        assert!(Instant::now() < end, "it never happens that {what}");
        sleep(Duration::from_secs(1)).await;
    }
}

impl Scene {
    /// Makes all disks, and starts all processes but the compactor.
    pub async fn start() -> Self {
        let folder = std::env::var_os("OUROBLOB_DISK_TEST").unwrap_or_else(|| {
            panic!("this makes disks as root, and lets them fail: only `just disk-test` runs it")
        });
        // One for each test, as each has a cluster of its own
        let folder = PathBuf::from(folder).join(format!("ouroblob-test-disks-{}", std::process::id()));
        fs::create_dir_all(&folder).expect("creates it");
        let disks = Disks(folder);
        disks.run(&["check"]);
        for node in 1..=NODES {
            for kind in ["ext4", "xfs"] {
                let disk = Disk { node, kind };
                disks.run(&["make", &disk.name(), kind, DISK]);
                disks.run(&["mount", &disk.name(), &path(&disks.0, node, disk)]);
            }
        }
        fs::create_dir_all(disks.0.join(format!("node{}", NODES + 1))).expect("creates it");

        let oxia = format!(
            "[oxia]\naddress = \"{}\"\nnamespace = \"default\"\n[cluster]\ninsecure_internal = true\n",
            ouroblob_test_oxia::address()
        );
        let node = |id: usize| {
            let (listen, internal, metrics) = (free_address(), free_address(), free_address());
            let dir = disks.0.join(format!("node{id}"));
            let config = format!(
                "id = {id}\ndir = {dir:?}\nmetrics.listen = \"{metrics}\"\n\
                 server = {{ listen = \"{listen}\", internal_listen = \"{internal}\", slots = 2 }}\n{oxia}"
            );
            Part { process: RefCell::new(Node::start(&config)), config, metrics }
        };
        let nodes: Vec<_> = (1..=NODES + 1).map(node).collect();
        nodes.iter().for_each(|node| _ = node.process.borrow().wait_for("the node runs"));
        let addresses: Vec<_> = (0..GATEWAYS).map(|_| free_address()).collect();
        let gateway = |address: &String| {
            Node::start_gateway(&format!(
                "[gateway]\nlisten = \"{address}\"\nthreads = 2\n\
                 [[gateway.keys]]\naccess_key = \"{ACCESS_KEY}\"\nsecret_key = \"{SECRET_KEY}\"\n{oxia}"
            ))
        };
        let gateways: Vec<_> = addresses.iter().map(gateway).collect();
        fs::write(disks.0.join("oxia.toml"), &oxia).expect("writes it");
        let seed = fastrand::u64(..);
        eprintln!("the seed is {seed}, but the processes and disks go their own ways");
        let clients = S3Clients {
            gateways: RefCell::new(
                addresses.iter().map(|address| Some(address.parse().expect("an address"))).collect(),
            ),
            bucket: "disks".to_owned(),
            access_key: ACCESS_KEY.to_owned(),
            secret_key: SECRET_KEY.to_owned(),
            random: RefCell::new(fastrand::Rng::with_seed(seed)),
            tls: None,
            versions: RefCell::default(),
            answers: RefCell::default(),
            // What gets old here would be deleted otherwise
            has_tags: false,
        };
        assert!(clients.make_bucket(PATIENCE).await, "no bucket can be made");
        let meta = aging::connect().await;
        Self { nodes, compactor: RefCell::default(), _gateways: gateways, clients, meta, disks }
    }

    /// Starts the compactor, or another one instead of it. It looks at everything at once then,
    /// and not after an hour.
    pub fn start_compactor(&self) {
        if let Some(mut last) = self.compactor.take() {
            last.signal(Signal::TERM);
            last.exit();
        }
        let oxia = fs::read_to_string(self.disks.0.join("oxia.toml")).expect("reads it");
        let config = format!("interval = \"1s\"\nrepair_after = \"20s\"\n{oxia}");
        self.compactor.replace(Some(Node::start_compactor(&config)));
    }

    /// Clients that know what must be in each object.
    pub fn day(&self) -> Day<'_> {
        let options = DayOptions {
            clients: 6,
            keep: 300 << 20,
            rate: 20 << 20,
            // Nothing in parts, so that each chunk is in the record of an object
            largest: 8 << 20,
            pause: Duration::from_millis(100),
            patience: PATIENCE,
        };
        Day::new(&self.clients, options, "some/")
    }

    /// Does something to a disk.
    pub fn disk(&self, command: &str, disk: Disk) {
        self.disks.run(&[command, &disk.name()]);
    }

    /// Lets the system forget all files, so that it must read them from the disks.
    pub fn forget_files(&self) {
        self.disks.run(&["forget-files"]);
    }

    /// Pulls a disk out of the node that has it.
    pub fn pull(&self, disk: Disk, node: usize) {
        // It counts as failing later if there are some
        let writing = self.metrics(disk, node);
        let writing = writing.iter().find(|line| line.starts_with("ouroblob_shelf_writing{"));
        eprintln!("volumes that are open on it: {writing:?}");
        self.disks.run(&["pull", &disk.name(), &path(&self.disks.0, node, disk)]);
    }

    /// Puts a disk that was pulled out into a node, once nobody has it open any more. It works
    /// again.
    pub async fn put_in(&self, disk: Disk, node: usize) {
        let name = disk.name();
        until(&format!("no node has {disk:?} open"), async || self.disks.try_run(&["is-free", &name])).await;
        self.disk("works", disk);
        self.disks.run(&["mount", &name, &path(&self.disks.0, node, disk)]);
    }

    pub fn fill(&self, disk: Disk, is_full: bool) {
        let command = if is_full { "fill" } else { "empty" };
        self.disks.run(&[command, &path(&self.disks.0, disk.node, disk)]);
    }

    /// Stops a node, and starts it again after `between`.
    pub fn restart(&self, node: usize, between: impl FnOnce()) {
        let part = &self.nodes[node - 1];
        part.process.borrow().signal(Signal::TERM);
        part.process.borrow_mut().exit();
        between();
        part.process.replace(Node::start(&part.config));
        part.process.borrow().wait_for("the node runs");
    }

    /// Mounts a disk again that works again, as somebody does who has looked at it.
    pub fn repair(&self, disk: Disk) {
        self.restart(disk.node, || {
            self.disk("works", disk);
            let dir = path(&self.disks.0, disk.node, disk);
            self.disks.run(&["umount", &dir]);
            self.disks.run(&["mount", &disk.name(), &dir]);
        });
    }

    /// Returns the metrics of a node about a disk, without those that are 0.
    fn metrics(&self, disk: Disk, node: usize) -> Vec<String> {
        let mut stream = TcpStream::connect(&self.nodes[node - 1].metrics).expect("connects");
        stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: a\r\n\r\n").expect("sends it");
        let mut page = String::new();
        stream.read_to_string(&mut page).expect("it answers");
        let dir = format!("dir=\"{}\"", path(&self.disks.0, node, disk));
        let lines = page.lines().filter(|line| line.contains(&dir) && !line.ends_with(" 0"));
        lines.map(str::to_owned).collect()
    }

    /// Returns the number of the shelf on a disk and its state, as the metrics of a node say.
    pub fn state(&self, disk: Disk, node: usize) -> Option<(u64, String)> {
        let lines = self.metrics(disk, node);
        let line = lines.iter().find(|line| line.starts_with("ouroblob_shelf_state{"))?;
        let label =
            |name: &str| Some(line.split_once(&format!("{name}=\""))?.1.split_once('"')?.0.to_owned());
        Some((label("shelf")?.parse().expect("a number"), label("state")?))
    }

    /// Returns what `ouroblob status` says.
    pub fn status(&self) -> Value {
        let output = program()
            .args(["status", "--json"])
            .arg(self.disks.0.join("oxia.toml"))
            .output()
            .expect("runs the program");
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        serde_json::from_slice(&output.stdout).expect("JSON")
    }

    /// Waits until the status says this of a shelf, and names it as a problem if it is one.
    pub async fn until_status(&self, shelf: u64, state: &str) {
        until(&format!("the status says that shelf {shelf} is {state}"), async || {
            let status = self.status();
            let shelves = status["shelves"].as_array().expect("a list");
            let found = shelves.iter().find(|found| found["id"] == shelf).expect("it is known");
            let problems = status["problems"].as_array().expect("a list");
            let mut problems = problems.iter().filter_map(Value::as_str);
            let name = format!("shelf {shelf}");
            let is_named = problems.any(|problem| {
                problem
                    .split_once(&name)
                    .is_some_and(|(_, rest)| !rest.starts_with(|next: char| next.is_ascii_digit()))
            });
            found["state"] == state && is_named == (state != "online")
        })
        .await;
    }

    /// Waits until a node has a disk again. Returns its shelf and its state.
    pub async fn until_usable(&self, disk: Disk, node: usize) -> (u64, String) {
        let mut found = None;
        until(&format!("node {node} has {disk:?}"), async || {
            found = self.state(disk, node);
            found.is_some()
        })
        .await;
        eprintln!("the metrics say {found:?}");
        found.expect("it has it")
    }

    /// Waits until the metrics of its node and the status say this of a disk. Returns its shelf.
    pub async fn until_state(&self, disk: Disk, node: usize, state: &str) -> u64 {
        let is_so = || self.state(disk, node).filter(|(_, now)| now == state);
        let mut last = None;
        until(&format!("the metrics say that {disk:?} is {state} in node {node}"), async || {
            let now = self.state(disk, node);
            if last.as_ref() != Some(&now) {
                eprintln!("they say {now:?}");
                last = Some(now);
            }
            is_so().is_some()
        })
        .await;
        let (shelf, _) = is_so().expect("it was so just now");
        self.until_status(shelf, state).await;
        shelf
    }

    /// Lets clients work for a while. Some of what they write must be confirmed, and all other
    /// disks work.
    pub async fn work(&self, day: &Day<'_>, seconds: u64, others_than: &[Disk]) {
        let before = day.numbers().written;
        let look = async {
            sleep(Duration::from_secs(seconds)).await;
            for node in 1..=NODES {
                for kind in ["ext4", "xfs"] {
                    if !others_than.iter().any(|other| (other.node, other.kind) == (node, kind)) {
                        let state = self.state(Disk { node, kind }, node);
                        assert!(state.is_some_and(|(_, state)| state == "online"), "{kind} of node {node}");
                    }
                }
            }
        };
        join(day.work(Duration::from_secs(seconds)), look).await;
        let written = day.numbers().written - before;
        assert!(written > seconds, "only {written} objects were written in {seconds} s");
    }

    /// Returns a chunk that has a copy on a shelf.
    pub async fn chunk_on(&self, shelf: u64) -> Chunk {
        let catalog = OxiaCatalog::new(self.meta.clone());
        for (_, bucket) in catalog.bucket_list().await.expect("Oxia works") {
            let mut start = None;
            loop {
                let page = catalog.object_walk(bucket.id, start.as_deref(), 1000).await.expect("Oxia works");
                for (_, object) in page.found {
                    let Contents::Chunks(chunks) = object.contents else { continue };
                    let is_there =
                        |chunk: &Chunk| chunk.offsets.iter().any(|offset| offset.shelf.get() == shelf);
                    if let Some(chunk) = chunks.into_iter().find(is_there) {
                        return chunk;
                    }
                }
                start = page.next;
                if start.is_none() {
                    break;
                }
            }
        }
        panic!("shelf {shelf} has no chunk");
    }

    /// Reads the copy of a chunk on this shelf from the node that has it now, whether the catalog
    /// still lists it or not.
    pub async fn read_on(&self, shelf: u64, chunk: &Chunk) {
        let offset = chunk.offsets.iter().find(|offset| offset.shelf.get() == shelf);
        let offset = *offset.expect("it has a copy there");
        let nodes = GrpcNodes::new(self.meta.clone());
        until(&format!("a chunk on shelf {shelf} can be read"), async || {
            match nodes.chunk_read(offset, chunk.crc32c).await {
                Ok(data) => {
                    assert_eq!((data.len() as u64, crc32c::crc32c(&data)), (chunk.length, chunk.crc32c));
                    true
                }
                Err(error) => {
                    eprintln!("{error}");
                    false
                }
            }
        })
        .await;
    }

    /// Reads all that was confirmed, and waits until each chunk has three copies again, of which
    /// none is on a shelf that is `gone`.
    pub async fn check(&self, day: &Day<'_>, gone: &[u64]) {
        day.check_all().await;
        eprintln!("{}", day.numbers());
        assert_eq!(day.wrong(), Vec::<String>::new());
        // The writer of a new one may still add the last copy, so nobody else does
        aging::make_old(&self.meta, &["object"], "some").await;
        self.start_compactor();
        let catalog = OxiaCatalog::new(self.meta.clone());
        until(&format!("all chunks have three copies, without {gone:?}"), async || {
            let (mut count, mut short) = (0, 0);
            for (_, bucket) in catalog.bucket_list().await.expect("Oxia works") {
                let mut start = None;
                loop {
                    let page = catalog.object_walk(bucket.id, start.as_deref(), 1000).await;
                    let page = page.expect("Oxia works");
                    assert!(page.damaged.is_empty(), "{:?}", page.damaged);
                    for (name, object) in page.found {
                        let Contents::Chunks(chunks) = object.contents else { panic!("{name} has parts") };
                        for chunk in chunks {
                            let shelves = chunk.offsets.iter().map(|offset| offset.shelf.get());
                            let shelves: BTreeSet<_> =
                                shelves.filter(|shelf| !gone.contains(shelf)).collect();
                            count += 1;
                            short += usize::from(shelves.len() < 3 || chunk.offsets.len() != shelves.len());
                        }
                    }
                    start = page.next;
                    if start.is_none() {
                        break;
                    }
                }
            }
            eprintln!("{short} of {count} chunks lack a copy");
            count > 0 && short == 0
        })
        .await;
    }
}

/// Where a disk is mounted in a node.
fn path(folder: &Path, node: usize, disk: Disk) -> String {
    let number = if disk.kind == "ext4" { 1 } else { 2 };
    folder.join(format!("node{node}/disk{number}")).to_str().expect("it is text").to_owned()
}
