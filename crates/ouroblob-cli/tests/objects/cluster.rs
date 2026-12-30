use std::net::SocketAddr;
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use ouroblob_meta::Cluster as _;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_sdk::ClientOptions;
use ouroblob_sdk::OxiaClient;
use ouroblob_shelf::Directory;
use ouroblob_shelf::FileSystem;
use ouroblob_test_oxia::address;
use ouroblob_trust::Secrets;
use ouroblob_trust::Trust;
use tempfile::TempDir;

use crate::process::Node;

/// The only one of a standalone Oxia.
const NAMESPACE: &str = "default";
/// What the nodes know, and nobody else.
const SECRET: &str = "the secret of a cluster for tests";
/// How long a node may take to say what room it has.
const PATIENCE: Duration = Duration::from_secs(30);

/// Nodes with a disk each. No other test has any in the same Oxia.
pub struct Cluster {
    pub nodes: Vec<Node>,
    pub meta: OxiaMeta,
    /// Where they listen for users and for others. Other runs of this test have others.
    addresses: Vec<SocketAddr>,
    dir: TempDir,
}

impl Cluster {
    /// Starts so many nodes, unless the file system can't stand for disks, as in some
    /// containers.
    pub async fn start(count: usize) -> Option<Self> {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
        if let Err(error) = FileSystem::disk(&Directory::open(dir.path()).await.expect("opens it")).await {
            eprintln!("skipped: {error}");
            return None;
        }
        let options = OxiaOptions {
            address: address().to_owned(),
            namespace: NAMESPACE.to_owned(),
            session_timeout: Duration::from_secs(10),
        };
        let meta = OxiaMeta::connect(options).await.expect("connects");
        let addresses = free_addresses(2 * count);
        let mut cluster = Self { nodes: Vec::new(), meta, addresses, dir };
        for id in 1..=count {
            std::fs::create_dir_all(cluster.node_dir(id).join("disk1")).expect("creates it");
            cluster.nodes.push(cluster.start_node(id));
        }
        cluster.until_writable(count).await;
        Some(cluster)
    }

    pub fn node_dir(&self, id: usize) -> PathBuf {
        self.dir.path().join(format!("node{id}"))
    }

    /// Starts a node, for the first time or again.
    pub fn start_node(&self, id: usize) -> Node {
        let dir = self.node_dir(id);
        Node::start(&format!(
            "id = {id}\ndir = {dir:?}\nallow_unmounted = true\n\
             [oxia]\naddress = \"{}\"\nnamespace = \"{NAMESPACE}\"\n\
             [server]\nlisten = \"{}\"\ninternal_listen = \"{}\"\nslots = 2\n\
             [cluster]\nsecret = \"{SECRET}\"\n",
            address(),
            self.addresses[2 * id - 2],
            self.addresses[2 * id - 1]
        ))
    }

    /// Waits until exactly so many nodes take data.
    pub async fn until_writable(&self, count: usize) {
        let end = Instant::now() + PATIENCE;
        loop {
            let nodes = self.meta.node_list().await.expect("Oxia works");
            let writable = nodes
                .iter()
                .filter(|node| node.stats.is_some_and(|stats| stats.ssd.writable + stats.hdd.writable > 0));
            if writable.count() == count {
                return;
            }
            assert!(Instant::now() < end, "{nodes:?}");
            compio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// What the nodes trust.
    pub fn trust(&self) -> Trust {
        Trust::new(Secrets { secret: Some(SECRET.to_owned()), ..Secrets::default() })
    }

    /// Connects a client, which only knows where Oxia is.
    pub async fn client(&self) -> OxiaClient {
        let (address, namespace) = (address().to_owned(), NAMESPACE.to_owned());
        let options = ClientOptions { address, namespace, zone: String::new() };
        OxiaClient::connect(options).await.expect("connects").with_trust(self.trust())
    }
}

/// Returns addresses that nobody listens on.
fn free_addresses(count: usize) -> Vec<SocketAddr> {
    let listeners: Vec<_> =
        (0..count).map(|_| TcpListener::bind("127.0.0.1:0").expect("a free port")).collect();
    listeners.iter().map(|listener| listener.local_addr().expect("it has one")).collect()
}
