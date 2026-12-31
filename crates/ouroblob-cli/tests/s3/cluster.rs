use std::fs;
use std::net::TcpListener;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use compio::runtime::Runtime;
use ouroblob_shelf::Directory;
use ouroblob_shelf::FileSystem;
use ouroblob_test_s3::ACCESS_KEY;
use ouroblob_test_s3::SECRET_KEY;
use tempfile::TempDir;

use crate::process::Node;

/// The nodes of one cluster have the same ids as those of another, in the same Oxia.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// Nodes and a gateway, which are killed when this is dropped.
pub struct Cluster {
    /// Where the gateway listens.
    pub address: String,
    _processes: Vec<Node>,
    _dir: TempDir,
    _turn: MutexGuard<'static, ()>,
}

impl Cluster {
    /// Starts so many nodes, each with a folder for a disk, or none where a folder can't
    /// stand for a disk.
    pub fn start(nodes: u64) -> Option<Self> {
        let turn = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
        let runtime = Runtime::new().expect("a runtime");
        if let Err(error) =
            runtime.block_on(async { FileSystem::disk(&Directory::open(dir.path()).await?).await })
        {
            // As in some containers
            eprintln!("skipped: {error}");
            return None;
        }
        let mut processes = Vec::new();
        for id in 1..=nodes {
            let shelves = dir.path().join(format!("node{id}"));
            fs::create_dir_all(shelves.join("disk1")).expect("creates it");
            let (listen, internal) = (free_address(), free_address());
            let config = format!(
                "id = {id}\ndir = {shelves:?}\nallow_unmounted = true\ncluster.insecure_internal = true\n\
                 server = {{ listen = \"{listen}\", internal_listen = \"{internal}\", slots = 2 }}\n"
            );
            let node = Node::start(&(config + &oxia()));
            node.wait_for("opened the shelf");
            node.wait_for("the node runs");
            processes.push(node);
        }
        let address = free_address();
        let gateway = Node::start_gateway(&format!(
            "{}[gateway]\nlisten = \"{address}\"\nthreads = 2\n\
             [[gateway.keys]]\naccess_key = \"{ACCESS_KEY}\"\nsecret_key = \"{SECRET_KEY}\"\n",
            oxia()
        ));
        gateway.wait_for("the gateway runs");
        processes.push(gateway);
        Some(Self { address, _processes: processes, _dir: dir, _turn: turn })
    }
}

/// The part of a config about the only namespace of a standalone Oxia.
pub fn oxia() -> String {
    format!("[oxia]\naddress = \"{}\"\nnamespace = \"default\"\n", ouroblob_test_oxia::address())
}

/// Returns an address that nobody listens on. No connection of another test
/// can take it before it is used, as those come from 127.0.0.1.
fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.2:0").expect("a free port");
    listener.local_addr().expect("its address").to_string()
}
