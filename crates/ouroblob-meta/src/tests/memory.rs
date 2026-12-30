use std::cell::Cell;

use super::*;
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

    async fn leave(&self, meta: MemoryMeta) {
        meta.end_session();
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
        let key = key::node_online(id);
        let state = self.store.lock();
        state.value(&key).map(|value| encoding::read::node(&key, value).expect("a node"))
    }

    async fn stats(&self, node: NodeId, shelf: ShelfId) -> (Option<NodeStats>, Option<ShelfStats>) {
        let state = self.store.lock();
        let node = key::stats(&key::node_online(node));
        let shelf = key::stats(&key::shelf_online(shelf));
        (
            state.value(&node).map(|value| encoding::read::node_stats(&node, value).expect("stats")),
            state.value(&shelf).map(|value| encoding::read::shelf_stats(&shelf, value).expect("stats")),
        )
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
    owner.claim_node(node, NodeRecord::default()).await.expect("claims it");
    owner.end_session();
    let result = owner.report_node(node, NodeStats::default()).await;
    assert!(matches!(result, Err(Error::NotClaimed { .. })), "{result:?}");
    let claim = owner.claim_node(node, NodeRecord::default()).await.expect("claims it again");
    assert_eq!(claim, Claim::New);
    owner.report_node(node, NodeStats::default()).await.expect("has it again");
}
