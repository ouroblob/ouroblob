use std::net::SocketAddr;
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use ouroblob::objects::ClientOptions;
use ouroblob::objects::OxiaClient;
use ouroblob_meta::Cluster as _;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_shelf::Directory;
use ouroblob_shelf::FileSystem;
use ouroblob_test_oxia::address;
use ouroblob_trust::Certificates;
use ouroblob_trust::Secrets;
use ouroblob_trust::Trust;
use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::CertifiedIssuer;
use rcgen::IsCa;
use rcgen::KeyPair;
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
    /// The address of the Oxia.
    oxia: String,
    /// Where they listen for users and for others. Other runs of this test have others.
    addresses: Vec<SocketAddr>,
    /// What all of them have, if their connections are encrypted.
    certificates: Option<Certificates>,
    dir: TempDir,
}

impl Cluster {
    /// Starts so many nodes, unless the file system can't stand for disks, as in some
    /// containers. Their connections use TLS if they are to be encrypted.
    pub async fn start(count: usize, encrypted: bool) -> Option<Self> {
        Self::start_with(count, encrypted, address().to_owned()).await
    }

    /// Like [`start`](Self::start), but with the Oxia at that address.
    pub async fn start_with(count: usize, encrypted: bool, oxia: String) -> Option<Self> {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
        if let Err(error) = FileSystem::disk(&Directory::open(dir.path()).await.expect("opens it")).await {
            eprintln!("skipped: {error}");
            return None;
        }
        let meta = connect(&oxia).await;
        let addresses = free_addresses(2 * count);
        let mut cluster = Self {
            nodes: Vec::new(),
            meta,
            oxia,
            addresses,
            certificates: encrypted.then(certificates),
            dir,
        };
        for id in 1..=count {
            std::fs::create_dir_all(cluster.node_dir(id).join("disk1")).expect("creates it");
            cluster.nodes.push(cluster.start_node(id));
        }
        cluster.until_writable(count).await;
        Some(cluster)
    }

    /// Starts all nodes and connections anew, after `restore` has changed what Oxia has.
    #[allow(dead_code, reason = "only the test of a restore uses it")]
    pub async fn restart(&mut self, restore: impl FnOnce()) {
        let count = self.nodes.len();
        self.nodes.clear();
        restore();
        self.meta = connect(&self.oxia).await;
        self.nodes = (1..=count).map(|id| self.start_node(id)).collect();
        // Oxia lists all of them for a while anyway, as it still has their sessions of that time
        self.nodes.iter().for_each(|node| drop(node.wait_for("the node runs")));
        self.until_writable(count).await;
    }

    pub fn node_dir(&self, id: usize) -> PathBuf {
        self.dir.path().join(format!("node{id}"))
    }

    /// Starts a node, for the first time or again.
    pub fn start_node(&self, id: usize) -> Node {
        let dir = self.node_dir(id);
        let tls = self.certificates.iter().map(|Certificates { ca, certificate, key }| {
            let [ca, certificate, key] = [ca, certificate, key].map(|pem| String::from_utf8_lossy(pem));
            format!("[cluster.tls]\nca = '''{ca}'''\ncertificate = '''{certificate}'''\nkey = '''{key}'''\n")
        });
        let tls: String = tls.collect();
        Node::start(&format!(
            "id = {id}\ndir = {dir:?}\nallow_unmounted = true\n\
             [oxia]\naddress = \"{}\"\nnamespace = \"{NAMESPACE}\"\n\
             [server]\nlisten = \"{}\"\ninternal_listen = \"{}\"\nslots = 2\n\
             [cluster]\nsecret = \"{SECRET}\"\n{tls}",
            self.oxia,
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
        let trust = Trust::new(Secrets { secret: Some(SECRET.to_owned()), ..Secrets::default() });
        match &self.certificates {
            Some(certificates) => trust.with_tls(certificates.clone()).expect("they belong together"),
            None => trust,
        }
    }

    /// Where its Oxia is.
    pub fn oxia(&self) -> &str {
        &self.oxia
    }

    /// Connects a client, which only knows where Oxia is.
    pub async fn client(&self) -> OxiaClient {
        let (address, namespace) = (self.oxia.clone(), NAMESPACE.to_owned());
        let options = ClientOptions { address, namespace, ..ClientOptions::default() };
        OxiaClient::connect(options).await.expect("connects").with_trust(self.trust())
    }
}

async fn connect(address: &str) -> OxiaMeta {
    let options = OxiaOptions {
        namespace: NAMESPACE.to_owned(),
        session_timeout: Duration::from_secs(10),
        ..OxiaOptions::new(address)
    };
    // Before the first node, too
    OxiaMeta::connect_or_create(options).await.expect("connects")
}

/// Makes a CA, and a certificate for everything on this machine.
fn certificates() -> Certificates {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = || KeyPair::generate().expect("a key");
    let ca = CertifiedIssuer::self_signed(params, key()).expect("signs it");
    let (key, params) = (key(), CertificateParams::new(["127.0.0.1".to_owned()]).expect("an address"));
    let certificate = params.signed_by(&key, &ca).expect("signs it");
    Certificates {
        ca: ca.pem().into(),
        certificate: certificate.pem().into(),
        key: key.serialize_pem().into(),
    }
}

/// Returns addresses that nobody listens on.
fn free_addresses(count: usize) -> Vec<SocketAddr> {
    let listeners: Vec<_> =
        (0..count).map(|_| TcpListener::bind("127.0.0.1:0").expect("a free port")).collect();
    listeners.iter().map(|listener| listener.local_addr().expect("it has one")).collect()
}
