//! These need an Oxia server: `just oxia-test`.

use std::env;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use super::*;
use crate::meta::tests::Cluster;
use crate::meta::tests::meta_tests;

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
}

impl Cluster for OxiaCluster {
    type Meta = OxiaMeta;

    async fn join(&self) -> OxiaMeta {
        OxiaMeta::connect(options()).await.expect("connects")
    }

    async fn leave(&self, meta: OxiaMeta) {
        meta.close().await.expect("closes");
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
        let node = key::stats(&key::node_online(node));
        let shelf = key::stats(&key::shelf_online(shelf));
        let (of_node, of_shelf) = (self.reader.get(&node).await, self.reader.get(&shelf).await);
        (
            of_node
                .expect("reads it")
                .map(|found| encoding::read::node_stats(&node, value(&found)).expect("stats")),
            of_shelf
                .expect("reads it")
                .map(|found| encoding::read::shelf_stats(&shelf, value(&found)).expect("stats")),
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
