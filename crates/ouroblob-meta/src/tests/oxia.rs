//! They need Docker, for an Oxia server.

use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Instant;

use super::*;
use crate::meta::tests::Cluster;
use crate::meta::tests::meta_tests;
use crate::meta::tests::soon;
use crate::meta_cache::MAX_AGE;
use crate::meta_cache::tests::knows;

/// The shortest one that Oxia takes is 2 seconds.
const SHORT_SESSION: Duration = Duration::from_secs(2);

fn options() -> OxiaOptions {
    let address = ouroblob_test_oxia::address();
    // The only namespace of a standalone server.
    OxiaOptions { namespace: "default".into(), ..OxiaOptions::new(address) }
}

/// The server that the tests share.
struct OxiaCluster {
    reader: OxiaMeta,
}

impl OxiaCluster {
    async fn connect() -> Self {
        Self { reader: OxiaMeta::connect_or_create(options()).await.expect("connects") }
    }

    /// Reads the stats next to a claim.
    async fn stats_of(&self, claim: &str) -> Option<GetResult> {
        self.reader.get_beside(&key::stats(claim), claim).await.expect("reads it")
    }
}

impl Cluster for OxiaCluster {
    type Meta = OxiaMeta;

    async fn join(&self) -> OxiaMeta {
        OxiaMeta::connect_or_create(options()).await.expect("connects")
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
            of_shelf.map(|found| encoding::decode_shelf_stats(&shelf, value(&found)).expect("stats")),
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
}

#[compio::test]
async fn test_connecting_writes_the_defaults_of_the_config() {
    let cluster = OxiaCluster::connect().await;
    for (key, _) in config::defaults() {
        assert!(cluster.reader.get(&key).await.expect("reads it").is_some());
    }
}

#[compio::test]
async fn test_an_address_where_nobody_listens_is_an_error_at_once() {
    // Not a free port that was just given back: another test may take it
    let started = Instant::now();
    let error = OxiaMeta::connect(OxiaOptions::new("127.0.0.1:1")).await.expect_err("nobody listens");
    assert!(matches!(error, Error::Unreachable(_)), "{error}");
    assert!(error.to_string().contains("refused"), "{error}");
    assert!(started.elapsed() < REACH_TIMEOUT);
}

async fn connect_with_short_session() -> OxiaMeta {
    let options = OxiaOptions { session_timeout: SHORT_SESSION, ..options() };
    OxiaMeta::connect_or_create(options).await.expect("connects")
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
async fn test_a_process_whose_session_expired_must_claim_again() {
    let cluster = OxiaCluster::connect().await;
    let owner = connect_with_short_session().await;
    let node = NodeId::new(cluster.unique());
    let shelf = ShelfId::new(cluster.unique());
    owner.node_claim(node, NodeRecord::default()).await.expect("claims it");
    owner.shelf_claim(shelf, node).await.expect("claims it");
    outlive_short_sessions(&cluster, node).await;

    let result = owner.node_report(node, NodeStats::default()).await;
    assert!(matches!(result, Err(Error::NotClaimed { .. })), "{result:?}");
    assert_eq!(cluster.node(node).await, None);
    let claim = owner.node_claim(node, NodeRecord::default()).await.expect("claims it again");
    assert_eq!(claim, Claim::New);
    assert_eq!(owner.shelf_claim(shelf, node).await.expect("claims it again"), Claim::New);
    owner.node_report(node, NodeStats::default()).await.expect("has it again");
}

#[compio::test]
async fn test_a_process_whose_session_expired_leaves_the_new_owner_alone() {
    let cluster = OxiaCluster::connect().await;
    let (old, new) = (connect_with_short_session().await, cluster.join().await);
    let node = NodeId::new(cluster.unique());
    old.node_claim(node, NodeRecord::default()).await.expect("claims it");
    outlive_short_sessions(&cluster, node).await;

    let record = NodeRecord { version: "new".into(), ..NodeRecord::default() };
    new.node_claim(node, record.clone()).await.expect("the node is free");
    let result = old.node_report(node, NodeStats::default()).await;
    assert!(matches!(result, Err(Error::NotClaimed { .. })), "{result:?}");
    let result = old.node_claim(node, NodeRecord::default()).await;
    assert!(matches!(result, Err(Error::NodeClaimed { .. })), "{result:?}");
    assert_eq!(cluster.node(node).await, Some(record));
}

fn new_shelf(cluster: &OxiaCluster) -> NewShelf {
    NewShelf {
        uuid: Uuid::from_u128(cluster.unique().into()),
        disk: ouroblob_types::Disk::Ssd,
        zone: String::new(),
        capacity_bytes: 1,
        filesystem: String::new(),
        device: String::new(),
        serial: String::new(),
    }
}

#[compio::test]
async fn test_an_id_that_was_given_out_but_not_used_is_skipped() {
    let cluster = OxiaCluster::connect().await;
    let meta = cluster.join().await;
    // What a process leaves that stops between the two writes.
    let skipped = meta.next_shelf_id().await.expect("an id");
    assert!(meta.shelf_register(new_shelf(&cluster)).await.expect("registers it").id > skipped);
    assert_eq!(cluster.shelf(skipped).await, None);
}

#[compio::test]
async fn test_stats_have_the_session_of_their_claim() {
    let cluster = OxiaCluster::connect().await;
    let owner = cluster.join().await;
    // So many that they are on all shards
    for _ in 0..20 {
        let (node, shelf) = (NodeId::new(cluster.unique()), ShelfId::new(cluster.unique()));
        owner.node_claim(node, NodeRecord::default()).await.expect("claims it");
        owner.shelf_claim(shelf, node).await.expect("claims it");
        owner.node_report(node, NodeStats::default()).await.expect("has it");
        let stats =
            ShelfStats { status: crate::ShelfStatus::Online, total_bytes: 2, free_bytes: 1, volumes: 0 };
        owner.shelf_report(shelf, stats).await.expect("has it");
        for claim in [key::node_online(node), key::shelf_online(shelf)] {
            let stats = cluster.stats_of(&claim).await.expect("on the shard of the claim");
            let claim = cluster.reader.get(&claim).await.expect("reads it").expect("is claimed");
            assert!(claim.version.session_id.is_some());
            assert_eq!(stats.version.session_id, claim.version.session_id);
        }
    }
}

#[compio::test]
async fn test_a_process_that_lost_claims_closes_and_leaves_the_new_owner_alone() {
    let cluster = OxiaCluster::connect().await;
    let (old, new) = (connect_with_short_session().await, cluster.join().await);
    let (taken, free) = (NodeId::new(cluster.unique()), NodeId::new(cluster.unique()));
    for node in [taken, free] {
        old.node_claim(node, NodeRecord::default()).await.expect("claims it");
        old.node_report(node, NodeStats::default()).await.expect("has it");
    }
    outlive_short_sessions(&cluster, taken).await;
    let record = NodeRecord { version: "new".into(), ..NodeRecord::default() };
    new.node_claim(taken, record.clone()).await.expect("the node is free");
    new.node_report(taken, NodeStats::default()).await.expect("has it");

    old.close().await.expect("closes");
    assert_eq!(cluster.node(taken).await, Some(record));
    assert!(cluster.stats_of(&key::node_online(taken)).await.is_some());
}

/// Stands between a client and the server, and can cut them off from each other.
struct Proxy {
    address: String,
    /// The connections, until they are cut.
    streams: Arc<Mutex<Option<Vec<TcpStream>>>>,
    /// Whether answers wait.
    held: Arc<AtomicBool>,
}

impl Proxy {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let address = listener.local_addr().expect("its address").to_string();
        let streams = Arc::new(Mutex::new(Some(Vec::new())));
        let accepted = Arc::clone(&streams);
        let held = Arc::new(AtomicBool::new(false));
        let hold = Arc::clone(&held);
        thread::spawn(move || {
            for client in listener.incoming() {
                let client = client.expect("accepts it");
                // Once it is cut, new connections end at once
                let Some(streams) = &mut *accepted.lock().expect("no panic") else { return };
                let server = TcpStream::connect(options().address).expect("the server listens");
                let never = Arc::default();
                for (from, to, held) in [(&client, &server, &never), (&server, &client, &hold)] {
                    let (mut from, mut to, held) = (clone(from), clone(to), Arc::clone(held));
                    streams.push(clone(&from));
                    thread::spawn(move || {
                        // It ends with an error when it is cut
                        _ = pass_on(&mut from, &mut to, &held);
                        _ = to.shutdown(Shutdown::Both);
                    });
                }
            }
        });
        Self { address, streams, held }
    }

    /// Ends all connections, and lets no new ones through.
    fn cut(&self) {
        for stream in self.streams.lock().expect("no panic").take().into_iter().flatten() {
            _ = stream.shutdown(Shutdown::Both);
        }
    }

    /// Makes the answers of the server wait, or lets them through again.
    fn hold(&self, held: bool) {
        self.held.store(held, Ordering::SeqCst);
    }

    /// Starts a process that reaches the server through this, and soon gives up
    /// if it can't.
    async fn join(&self) -> OxiaMeta {
        let options = OxiaOptions { address: self.address.clone(), ..options() };
        let meta = OxiaMeta::connect_or_create(options.clone()).await.expect("connects");
        let client = OxiaClient::builder()
            .service_address(options.address)
            .namespace(options.namespace)
            .identity(meta.identity.clone())
            .request_timeout(Duration::from_secs(2))
            .build();
        OxiaMeta { client: client.await.expect("connects"), ..meta }
    }
}

fn pass_on(from: &mut TcpStream, to: &mut TcpStream, held: &AtomicBool) -> std::io::Result<()> {
    let mut bytes = [0; 4096];
    loop {
        let count = from.read(&mut bytes)?;
        if count == 0 {
            return Ok(());
        }
        while held.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(1));
        }
        to.write_all(&bytes[..count])?;
    }
}

fn clone(stream: &TcpStream) -> TcpStream {
    stream.try_clone().expect("clones it")
}

#[compio::test]
async fn test_deleted_claims_are_gone_even_if_the_session_stays() {
    let cluster = OxiaCluster::connect().await;
    let proxy = Proxy::start();
    let owner = proxy.join().await;
    let node = NodeId::new(cluster.unique());
    owner.node_claim(node, NodeRecord::default()).await.expect("claims it");
    owner.node_report(node, NodeStats::default()).await.expect("has it");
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
async fn test_closing_fails_if_the_claims_stay() {
    let cluster = OxiaCluster::connect().await;
    let proxy = Proxy::start();
    let owner = proxy.join().await;
    let node = NodeId::new(cluster.unique());
    owner.node_claim(node, NodeRecord::default()).await.expect("claims it");
    proxy.cut();
    let error = owner.close().await.expect_err("can't reach it");
    assert!(matches!(error, Error::Unreachable(_)), "{error}");
    assert!(cluster.node(node).await.is_some());
}

/// Looks for a shelf until its record is remembered.
async fn remember(meta: &OxiaMeta, uuid: Uuid) {
    soon(async || {
        meta.shelf_find(uuid).await.expect("looks");
        knows(&meta.cache, &key::shelf(uuid))
    })
    .await;
}

async fn state(meta: &OxiaMeta, uuid: Uuid) -> Option<ShelfState> {
    meta.shelf_find(uuid).await.expect("looks").map(|shelf| shelf.state)
}

#[compio::test]
async fn test_what_another_process_changes_is_seen_soon() {
    let cluster = OxiaCluster::connect().await;
    let (reader, writer) = (cluster.join().await, cluster.join().await);
    let shelf = new_shelf(&cluster);
    let uuid = shelf.uuid;
    assert_eq!(state(&reader, uuid).await, None);
    writer.shelf_register(shelf).await.expect("registers it");
    assert_eq!(
        state(&reader, uuid).await,
        Some(ShelfState::Registered),
        "that there is none isn't remembered"
    );
    remember(&reader, uuid).await;
    writer.shelf_set_state(uuid, ShelfState::Registered, ShelfState::Active).await.expect("changes it");
    soon(async || state(&reader, uuid).await == Some(ShelfState::Active)).await;
}

#[compio::test]
async fn test_a_process_sees_its_own_changes_at_once() {
    let cluster = OxiaCluster::connect().await;
    let meta = cluster.join().await;
    for _ in 0..20 {
        let shelf = new_shelf(&cluster);
        let uuid = shelf.uuid;
        meta.shelf_register(shelf).await.expect("registers it");
        assert_eq!(state(&meta, uuid).await, Some(ShelfState::Registered));
        remember(&meta, uuid).await;
        meta.shelf_set_state(uuid, ShelfState::Registered, ShelfState::Active).await.expect("changes it");
        assert_eq!(state(&meta, uuid).await, Some(ShelfState::Active));
    }
}

#[compio::test]
async fn test_what_is_remembered_needs_no_oxia_but_only_for_a_while() {
    let cluster = OxiaCluster::connect().await;
    let proxy = Proxy::start();
    let reader = proxy.join().await;
    let shelf = new_shelf(&cluster);
    let uuid = shelf.uuid;
    cluster.reader.shelf_register(shelf).await.expect("registers it");
    remember(&reader, uuid).await;
    proxy.cut();
    assert_eq!(state(&reader, uuid).await, Some(ShelfState::Registered));
    compio::time::sleep(MAX_AGE).await;
    let error = reader.shelf_find(uuid).await.expect_err("it may have changed since");
    assert!(matches!(error, Error::Unreachable(_)), "{error}");
}

#[compio::test]
async fn test_another_thread_listens_when_one_is_gone() {
    let cluster = OxiaCluster::connect().await;
    let shelf = new_shelf(&cluster);
    let uuid = shelf.uuid;
    cluster.reader.shelf_register(shelf).await.expect("registers it");
    let cache = MetaCache::new(CACHE_LIMIT);
    let join = async || OxiaMeta::connect_with(options(), cache.clone()).await.expect("connects");
    let (first, second) = (join().await, join().await);
    remember(&first, uuid).await;
    assert!(knows(&second.cache, &key::shelf(uuid)));
    first.close().await.expect("closes");
    soon(async || !knows(&cache, &key::shelf(uuid))).await;
    let result = first.shelf_find(uuid).await;
    assert!(result.is_err(), "it is closed: {result:?}");
    compio::time::sleep(LISTEN_AGAIN).await;
    remember(&second, uuid).await;
    let clone = second.clone();
    drop(second);
    assert!(knows(&cache, &key::shelf(uuid)));
    drop(clone);
    soon(async || !knows(&cache, &key::shelf(uuid))).await;
}

#[compio::test]
async fn test_what_one_thread_writes_all_others_see_at_once() {
    let cache = MetaCache::new(CACHE_LIMIT);
    let writer = OxiaMeta::connect_with(options(), cache.clone()).await.expect("connects");
    let key = format!("test:{}", Uuid::new_v4());
    let mut version = writer.record_put(&key, b"0".to_vec(), None).await.expect("writes it");
    let (ask, asked) = std::sync::mpsc::channel::<u32>();
    let (answer, answers) = std::sync::mpsc::channel();
    let (reads, listened) = (key.clone(), cache.clone());
    let reader = thread::spawn(move || {
        compio::runtime::Runtime::new().expect("starts").block_on(async {
            let reader = OxiaMeta::connect_with(options(), listened).await.expect("connects");
            while let Ok(number) = asked.recv() {
                let reads = (0..number % 4 + 1).map(|_| reader.record_get_cached(&reads));
                let found = join_all(reads).await.into_iter().map(|found| found.expect("reads it"));
                answer.send(found.collect::<Vec<_>>()).expect("somebody waits");
            }
        });
    });
    let mut remembered = 0;
    for number in 1..200 {
        version = writer.record_put(&key, number.to_string().into(), version).await.expect("writes it");
        remembered += u32::from(knows(&cache, &key));
        ask.send(number).expect("it runs");
        for found in answers.recv().expect("it answers") {
            assert_eq!(found, Some(number.to_string().into()));
        }
    }
    assert!(remembered > 50, "{remembered}");
    drop(ask);
    reader.join().expect("no panic");
}

#[compio::test]
async fn test_an_answer_that_a_change_has_overtaken_is_not_remembered() {
    const A_WHILE: Duration = Duration::from_millis(500);
    let cluster = OxiaCluster::connect().await;
    let (proxy, writer) = (Proxy::start(), cluster.join().await);
    // Only its questions go through the proxy, not what it hears of changes
    let reader = OxiaMeta { client: proxy.join().await.client, ..cluster.join().await };
    let shelf = new_shelf(&cluster);
    let uuid = shelf.uuid;
    writer.shelf_register(shelf).await.expect("registers it");
    remember(&reader, uuid).await;
    reader.cache.clear();

    proxy.hold(true);
    let asking = reader.clone();
    let old = spawn(async move { state(&asking, uuid).await });
    compio::time::sleep(A_WHILE).await;
    writer.shelf_set_state(uuid, ShelfState::Registered, ShelfState::Active).await.expect("changes it");
    compio::time::sleep(A_WHILE).await;
    proxy.hold(false);
    assert_eq!(old.await.expect("no panic"), Some(ShelfState::Registered), "it was asked before the change");
    assert_eq!(state(&reader, uuid).await, Some(ShelfState::Active));
}
