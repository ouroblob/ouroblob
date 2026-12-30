use std::cell::Cell;

use super::*;
use crate::AUTO_REGISTER_SHELVES;
use crate::meta::tests::Cluster;
use crate::meta::tests::meta_tests;

#[derive(Default)]
struct MemoryCluster {
    store: MemoryStore,
    last: Cell<u64>,
}

impl Cluster for MemoryCluster {
    type Meta = MemoryMeta;

    async fn join(&self) -> MemoryMeta {
        self.store.connect()
    }

    async fn shelf(&self, id: ShelfId) -> Option<ShelfRecord> {
        let state = self.store.lock();
        state.records.iter().find_map(|(key, record)| {
            let uuid = key.strip_prefix("shelf:")?.parse().ok()?;
            let shelf = encoding::decode_shelf(key, uuid, &record.value).expect("a shelf");
            (shelf.id == id).then_some(shelf)
        })
    }

    async fn node(&self, id: NodeId) -> Option<NodeRecord> {
        self.store.node(id)
    }

    async fn stats(&self, node: NodeId, shelf: ShelfId) -> (Option<NodeStats>, Option<ShelfStats>) {
        (self.store.node_stats(node), self.store.shelf_stats(shelf))
    }

    fn unique(&self) -> u64 {
        self.last.set(self.last.get() + 1);
        self.last.get()
    }
}

meta_tests! {
    MemoryCluster::default(),
    #[cfg_attr(compio_sim, compio_sim::test)]
    #[cfg_attr(not(compio_sim), compio::test)]
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_process_that_lost_its_session_must_claim_again() {
    let owner = MemoryStore::new().connect();
    let node = NodeId::new(1);
    owner.node_claim(node, NodeRecord::default()).await.expect("claims it");
    owner.end_session();
    let result = owner.node_report(node, NodeStats::default()).await;
    assert!(matches!(result, Err(Error::NotClaimed { .. })), "{result:?}");
    let claim = owner.node_claim(node, NodeRecord::default()).await.expect("claims it again");
    assert_eq!(claim, Claim::New);
    owner.node_report(node, NodeStats::default()).await.expect("has it again");
}

#[test]
fn test_connecting_writes_the_defaults_of_the_config() {
    let store = MemoryStore::new();
    store.connect();
    let key = AUTO_REGISTER_SHELVES.key();
    assert_eq!(store.lock().value(&key), Some("true".as_bytes()));
    store.lock().put(key.clone(), "false".into(), None);
    store.connect();
    assert_eq!(store.lock().value(&key), Some("false".as_bytes()));
}
