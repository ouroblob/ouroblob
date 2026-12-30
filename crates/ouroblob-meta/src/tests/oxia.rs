//! The ignored ones need an Oxia server: `just oxia-test`.

use std::env;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread;

use super::*;
use crate::meta::tests::Cluster;
use crate::meta::tests::meta_tests;

/// The shortest one that Oxia takes is 2 seconds.
const SHORT_SESSION: Duration = Duration::from_secs(2);

fn options() -> OxiaOptions {
    let address = env::var("OUROBLOB_TEST_OXIA").expect("OUROBLOB_TEST_OXIA is the address of a server");
    // The only namespace of a standalone server.
    OxiaOptions { namespace: "default".into(), ..OxiaOptions::new(address) }
}

/// The server that the tests share.
struct OxiaCluster {
    reader: OxiaMeta,
}

impl OxiaCluster {
    async fn connect() -> Self {
        Self { reader: OxiaMeta::connect(options()).await.expect("connects") }
    }

    /// Reads the stats next to a claim.
    async fn stats_of(&self, claim: &str) -> Option<GetResult> {
        self.reader.get_beside(&key::stats(claim), claim).await.expect("reads it")
    }
}

impl Cluster for OxiaCluster {
    type Meta = OxiaMeta;

    async fn join(&self) -> OxiaMeta {
        OxiaMeta::connect(options()).await.expect("connects")
    }

    async fn shelf(&self, id: ShelfId) -> Option<ShelfRecord> {
        let found = self.reader.client.get(key::digits(id.get())).use_index(SHELF_ID_INDEX).await;
        let found = match found {
            Err(OxiaError::KeyNotFound) => return None,
            found => found.expect("reads the index"),
        };
        let uuid = found.key.strip_prefix("shelf:").and_then(|uuid| uuid.parse().ok()).expect("a uuid");
        Some(encoding::decode_shelf(&found.key, uuid, value(&found)).expect("a shelf"))
    }

    async fn node(&self, id: NodeId) -> Option<NodeRecord> {
        let key = key::node_online(id);
        let found = self.reader.get(&key).await.expect("reads it")?;
        Some(encoding::read::node(&key, value(&found)).expect("a node"))
    }

    async fn stats(&self, node: NodeId, shelf: ShelfId) -> (Option<NodeStats>, Option<ShelfStats>) {
        let (node, shelf) = (key::node_online(node), key::shelf_online(shelf));
        let (of_node, of_shelf) = (self.stats_of(&node).await, self.stats_of(&shelf).await);
        (
            of_node.map(|found| encoding::read::node_stats(&node, value(&found)).expect("stats")),
            of_shelf.map(|found| encoding::read::shelf_stats(&shelf, value(&found)).expect("stats")),
        )
    }

    fn unique(&self) -> u64 {
        // A random start, so that a server can be used for more than one run.
        static NEXT: OnceLock<AtomicU64> = OnceLock::new();
        let start = || AtomicU64::new(Uuid::new_v4().as_u64_pair().0 >> 1);
        NEXT.get_or_init(start).fetch_add(1, Ordering::Relaxed)
    }
}

meta_tests! {
    OxiaCluster::connect().await,
    #[compio::test]
    #[ignore = "needs an Oxia server"]
}

#[compio::test]
async fn test_an_address_where_nobody_listens_is_an_error_at_once() {
    let address = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
        listener.local_addr().expect("its address").to_string()
    };
    let started = Instant::now();
    let error = OxiaMeta::connect(OxiaOptions::new(address)).await.expect_err("nobody listens");
    assert!(matches!(error, Error::Unreachable(_)), "{error}");
    assert!(error.to_string().contains("refused"), "{error}");
    assert!(started.elapsed() < REACH_TIMEOUT);
}

async fn connect_with_short_session() -> OxiaMeta {
    let options = OxiaOptions { session_timeout: SHORT_SESSION, ..options() };
    OxiaMeta::connect(options).await.expect("connects")
}

/// Stops everything on this thread, and so the heartbeats, until the server
/// has ended the sessions of all clients on it that have a short one.
async fn outlive_short_sessions(cluster: &OxiaCluster, node: NodeId) {
    let started = Instant::now();
    while cluster.node(node).await.is_some() {
        assert!(started.elapsed() < Duration::from_secs(60), "the session didn't end");
        std::thread::sleep(SHORT_SESSION * 2);
    }
}

#[compio::test]
#[ignore = "needs an Oxia server"]
async fn test_a_process_whose_session_expired_must_claim_again() {
    let cluster = OxiaCluster::connect().await;
    let owner = connect_with_short_session().await;
    let node = NodeId::new(cluster.unique());
    let shelf = ShelfId::new(cluster.unique());
    owner.claim_node(node, NodeRecord::default()).await.expect("claims it");
    owner.claim_shelf(shelf, node).await.expect("claims it");
    outlive_short_sessions(&cluster, node).await;

    let result = owner.report_node(node, NodeStats::default()).await;
    assert!(matches!(result, Err(Error::NotClaimed { .. })), "{result:?}");
    assert_eq!(cluster.node(node).await, None);
    let claim = owner.claim_node(node, NodeRecord::default()).await.expect("claims it again");
    assert_eq!(claim, Claim::New);
    assert_eq!(owner.claim_shelf(shelf, node).await.expect("claims it again"), Claim::New);
    owner.report_node(node, NodeStats::default()).await.expect("has it again");
}

#[compio::test]
#[ignore = "needs an Oxia server"]
async fn test_a_process_whose_session_expired_leaves_the_new_owner_alone() {
    let cluster = OxiaCluster::connect().await;
    let (old, new) = (connect_with_short_session().await, cluster.join().await);
    let node = NodeId::new(cluster.unique());
    old.claim_node(node, NodeRecord::default()).await.expect("claims it");
    outlive_short_sessions(&cluster, node).await;

    let record = NodeRecord { version: "new".into(), ..NodeRecord::default() };
    new.claim_node(node, record.clone()).await.expect("the node is free");
    let result = old.report_node(node, NodeStats::default()).await;
    assert!(matches!(result, Err(Error::NotClaimed { .. })), "{result:?}");
    let result = old.claim_node(node, NodeRecord::default()).await;
    assert!(matches!(result, Err(Error::NodeClaimed { .. })), "{result:?}");
    assert_eq!(cluster.node(node).await, Some(record));
}

#[compio::test]
#[ignore = "needs an Oxia server"]
async fn test_an_id_that_was_given_out_but_not_used_is_skipped() {
    let cluster = OxiaCluster::connect().await;
    let meta = cluster.join().await;
    // What a process leaves that stops between the two writes.
    let skipped = meta.next_shelf_id().await.expect("an id");
    let shelf = NewShelf {
        uuid: Uuid::from_u128(cluster.unique().into()),
        disk: ouroblob_types::Disk::Ssd,
        zone: String::new(),
        capacity_bytes: 1,
        filesystem: String::new(),
        device: String::new(),
        serial: String::new(),
    };
    assert!(meta.register_shelf(shelf).await.expect("registers it").id > skipped);
    assert_eq!(cluster.shelf(skipped).await, None);
}

#[compio::test]
#[ignore = "needs an Oxia server"]
async fn test_stats_have_the_session_of_their_claim() {
    let cluster = OxiaCluster::connect().await;
    let owner = cluster.join().await;
    // So many that they are on all shards
    for _ in 0..20 {
        let (node, shelf) = (NodeId::new(cluster.unique()), ShelfId::new(cluster.unique()));
        owner.claim_node(node, NodeRecord::default()).await.expect("claims it");
        owner.claim_shelf(shelf, node).await.expect("claims it");
        owner.report_node(node, NodeStats::default()).await.expect("has it");
        let stats =
            ShelfStats { status: crate::ShelfStatus::Online, total_bytes: 2, free_bytes: 1, volumes: 0 };
        owner.report_shelf(shelf, stats).await.expect("has it");
        for claim in [key::node_online(node), key::shelf_online(shelf)] {
            let stats = cluster.stats_of(&claim).await.expect("on the shard of the claim");
            let claim = cluster.reader.get(&claim).await.expect("reads it").expect("is claimed");
            assert!(claim.version.session_id.is_some());
            assert_eq!(stats.version.session_id, claim.version.session_id);
        }
    }
}

#[compio::test]
#[ignore = "needs an Oxia server"]
async fn test_a_process_that_lost_claims_closes_and_leaves_the_new_owner_alone() {
    let cluster = OxiaCluster::connect().await;
    let (old, new) = (connect_with_short_session().await, cluster.join().await);
    let (taken, free) = (NodeId::new(cluster.unique()), NodeId::new(cluster.unique()));
    for node in [taken, free] {
        old.claim_node(node, NodeRecord::default()).await.expect("claims it");
        old.report_node(node, NodeStats::default()).await.expect("has it");
    }
    outlive_short_sessions(&cluster, taken).await;
    let record = NodeRecord { version: "new".into(), ..NodeRecord::default() };
    new.claim_node(taken, record.clone()).await.expect("the node is free");
    new.report_node(taken, NodeStats::default()).await.expect("has it");

    old.close().await.expect("closes");
    assert_eq!(cluster.node(taken).await, Some(record));
    assert!(cluster.stats_of(&key::node_online(taken)).await.is_some());
}

/// Stands between a client and the server, and can cut them off from each other.
struct Proxy {
    address: String,
    /// The connections, until they are cut.
    streams: Arc<Mutex<Option<Vec<TcpStream>>>>,
}

impl Proxy {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let address = listener.local_addr().expect("its address").to_string();
        let streams = Arc::new(Mutex::new(Some(Vec::new())));
        let accepted = Arc::clone(&streams);
        thread::spawn(move || {
            for client in listener.incoming() {
                let client = client.expect("accepts it");
                // Once it is cut, new connections end at once
                let Some(streams) = &mut *accepted.lock().expect("no panic") else { return };
                let server = TcpStream::connect(options().address).expect("the server listens");
                for (from, to) in [(&client, &server), (&server, &client)] {
                    let (mut from, mut to) = (clone(from), clone(to));
                    streams.push(clone(&from));
                    thread::spawn(move || {
                        // It ends with an error when it is cut
                        _ = std::io::copy(&mut from, &mut to);
                        _ = to.shutdown(Shutdown::Both);
                    });
                }
            }
        });
        Self { address, streams }
    }

    /// Ends all connections, and lets no new ones through.
    fn cut(&self) {
        for stream in self.streams.lock().expect("no panic").take().into_iter().flatten() {
            _ = stream.shutdown(Shutdown::Both);
        }
    }

    /// Starts a process that reaches the server through this, and soon gives up
    /// if it can't.
    async fn join(&self) -> OxiaMeta {
        let options = OxiaOptions { address: self.address.clone(), ..options() };
        let meta = OxiaMeta::connect(options.clone()).await.expect("connects");
        let client = OxiaClient::builder()
            .service_address(options.address)
            .namespace(options.namespace)
            .identity(meta.identity.clone())
            .request_timeout(Duration::from_secs(2))
            .build();
        OxiaMeta { client: client.await.expect("connects"), ..meta }
    }
}

fn clone(stream: &TcpStream) -> TcpStream {
    stream.try_clone().expect("clones it")
}

#[compio::test]
#[ignore = "needs an Oxia server"]
async fn test_deleted_claims_are_gone_even_if_the_session_stays() {
    let cluster = OxiaCluster::connect().await;
    let proxy = Proxy::start();
    let owner = proxy.join().await;
    let node = NodeId::new(cluster.unique());
    owner.claim_node(node, NodeRecord::default()).await.expect("claims it");
    owner.report_node(node, NodeStats::default()).await.expect("has it");
    // A record of the same session that isn't deleted
    let claim = key::node_online(node);
    let left = format!("{claim}:left");
    owner.client.put(&left, "").partition_key(&claim).ephemeral().await.expect("writes it");

    owner.release_all().await.expect("deletes them");
    proxy.cut();
    owner.close().await.expect("has nothing left to delete");
    assert!(cluster.reader.get_beside(&left, &claim).await.expect("reads it").is_some());
    assert_eq!(cluster.node(node).await, None);
    assert!(cluster.stats_of(&claim).await.is_none());
}

#[compio::test]
#[ignore = "needs an Oxia server"]
async fn test_closing_fails_if_the_claims_stay() {
    let cluster = OxiaCluster::connect().await;
    let proxy = Proxy::start();
    let owner = proxy.join().await;
    let node = NodeId::new(cluster.unique());
    owner.claim_node(node, NodeRecord::default()).await.expect("claims it");
    proxy.cut();
    let error = owner.close().await.expect_err("can't reach it");
    assert!(matches!(error, Error::Unreachable(_)), "{error}");
    assert!(cluster.node(node).await.is_some());
}
