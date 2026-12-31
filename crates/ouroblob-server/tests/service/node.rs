use std::path::PathBuf;
use std::pin::pin;
use std::rc::Rc;

use compio::runtime::JoinHandle;
use futures_channel::oneshot;
use futures_util::future::select;
use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_node::Ctl;
use ouroblob_node::NodeOptions;
use ouroblob_node::Reserve;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_server::Server;
use ouroblob_server::ServerOptions;
use ouroblob_trust::Secrets;
use ouroblob_trust::Trust;
use ouroblob_types::NodeId;
use tempfile::TempDir;

/// A node with one shelf, in this process.
pub struct Node {
    pub ctl: Rc<Ctl<MemoryMeta>>,
    address: String,
    internal_address: String,
    trust: Trust,
    stop: oneshot::Sender<()>,
    server: JoinHandle<()>,
    dir: TempDir,
}

impl Node {
    /// Starts a node, unless its file system has no UUID, as in some containers.
    pub async fn start(slots: usize) -> Option<Self> {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
        std::fs::create_dir(dir.path().join("disk1")).expect("creates it");
        let options = NodeOptions {
            id: NodeId::new(1),
            zone: String::new(),
            data_address: String::new(),
            replica_address: String::new(),
            dir: dir.path().into(),
            allow_unmounted: true,
            reserve: Reserve::default(),
        };
        let ctl = Rc::new(Ctl::start(MemoryStore::new().connect(), options).await.expect("starts"));
        if ctl.shelves().is_empty() {
            eprintln!("skipped: {:?}", ctl.problems());
            return None;
        }
        let options = ServerOptions {
            listen: "127.0.0.1:0".parse().expect("an address"),
            slots: slots.try_into().expect("at least one"),
            internal_listen: Some("127.0.0.1:0".parse().expect("an address")),
            sync: false,
            max_waiting: 74 << 20,
        };
        let secret = Some("the secret of a cluster for tests".to_owned());
        let trust = Trust::new(Secrets { secret, ..Secrets::default() });
        let mut server = Server::start(options, NodeId::new(1), trust.clone()).await.expect("starts");
        let address = format!("http://{}", server.address());
        let internal_address = format!("http://{}", server.internal_address().expect("it serves them"));
        let (stop, stopped) = oneshot::channel::<()>();
        let run_on = ctl.clone();
        let server = compio::runtime::spawn(async move {
            select(pin!(server.run(&run_on)), stopped).await;
            server.stop(&run_on).await.expect("no slot has failed");
        });
        Some(Self { ctl, address, internal_address, trust, stop, server, dir })
    }

    /// Connects a client.
    pub async fn client(&self) -> OuroblobClient<Channel> {
        OuroblobClient::connect(self.address.clone()).await.expect("connects")
    }

    /// Connects another node.
    pub async fn replica_client(&self) -> ReplicaClient<Channel> {
        let endpoint = Endpoint::from_shared(self.internal_address.clone()).expect("an address");
        let channel = endpoint.connect().await.expect("connects");
        let channel = channel.interceptor(self.trust.caller(NodeId::new(1)));
        ReplicaClient::new(channel).max_encoding_message_size(MAX_MESSAGE)
    }

    /// Connects somebody who doesn't know the secret.
    pub async fn stranger(&self) -> ReplicaClient<Channel> {
        ReplicaClient::connect(self.internal_address.clone()).await.expect("connects")
    }

    /// Returns the directory of the shelf.
    pub fn shelf(&self) -> PathBuf {
        self.dir.path().join("disk1")
    }

    /// Stops the node, which must let go of its shelf. Returns the directory it had.
    pub async fn stop(self) -> TempDir {
        self.stop.send(()).expect("it runs");
        self.server.await.expect("doesn't panic");
        self.ctl.stop().await.expect("the store works");
        self.dir
    }
}
