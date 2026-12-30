use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob_meta::Claim;
use ouroblob_meta::Cluster;
use ouroblob_meta::ConfigKey;
use ouroblob_meta::ConfigValue;
use ouroblob_meta::Error;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::Node;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfRecord;
use ouroblob_meta::ShelfState;
use ouroblob_meta::ShelfStats;
use ouroblob_meta::StoredRecord;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

/// The store of the cluster state as a gateway reaches it over a network. Every answer
/// takes a moment, and questions and answers can get lost.
#[derive(Clone, Debug)]
pub struct LossyStore {
    store: MemoryMeta,
    loss: Rc<Cell<f64>>,
}

impl LossyStore {
    /// Loses each question and each answer with the probability `loss`, which can change.
    pub fn new(store: MemoryMeta, loss: Rc<Cell<f64>>) -> Self {
        Self { store, loss }
    }

    async fn ask<T>(&self, question: impl AsyncFn() -> Result<T, Error>) -> Result<T, Error> {
        let lost = |what: &str| Err(Error::Unreachable(format!("the {what} got lost").into()));
        sleep(Duration::from_micros(below(3000))).await;
        if chance(self.loss.get()) {
            return lost("question");
        }
        let mut answer = question().await?;
        if chance(self.loss.get()) {
            sleep(Duration::from_millis(below(200))).await;
            if chance(0.5) {
                return lost("answer");
            }
            // The client asks again, and nobody knows that it did
            answer = question().await?;
        }
        sleep(Duration::from_micros(below(3000))).await;
        Ok(answer)
    }
}

impl Records for LossyStore {
    async fn record_get(&self, key: &str) -> Result<Option<StoredRecord>, Error> {
        self.ask(async || self.store.record_get(key).await).await
    }

    async fn record_get_cached(&self, key: &str) -> Result<Option<Bytes>, Error> {
        self.ask(async || self.store.record_get_cached(key).await).await
    }

    fn record_forget(&self, key: &str) {
        self.store.record_forget(key);
    }

    async fn record_put(
        &self,
        key: &str,
        value: Vec<u8>,
        expected: Option<RecordVersion>,
    ) -> Result<Option<RecordVersion>, Error> {
        self.ask(async || self.store.record_put(key, value.clone(), expected).await).await
    }

    async fn record_delete(&self, key: &str, expected: RecordVersion) -> Result<bool, Error> {
        self.ask(async || self.store.record_delete(key, expected).await).await
    }

    async fn record_scan(&self, start: &str, end: &str, limit: usize) -> Result<Vec<StoredRecord>, Error> {
        self.ask(async || self.store.record_scan(start, end, limit).await).await
    }
}

impl Cluster for LossyStore {
    async fn node_list(&self) -> Result<Vec<Node>, Error> {
        self.ask(async || self.store.node_list().await).await
    }

    async fn shelf_owner(&self, shelf: ShelfId) -> Result<Option<NodeId>, Error> {
        self.ask(async || self.store.shelf_owner(shelf).await).await
    }

    async fn shelf_list(&self) -> Result<Vec<(ShelfId, NodeId)>, Error> {
        self.ask(async || self.store.shelf_list().await).await
    }
}

/// Hands on what a gateway hardly ever asks.
macro_rules! hand_on {
    ($($name:ident($($arg:ident: $type:ty),*) -> $result:ty;)+) => {
        $(async fn $name(&self, $($arg: $type),*) -> Result<$result, Error> {
            self.store.$name($($arg),*).await
        })+
    };
}

impl Meta for LossyStore {
    hand_on! {
        shelf_register(shelf: NewShelf) -> ShelfRecord;
        shelf_find(uuid: Uuid) -> Option<ShelfRecord>;
        shelf_find_fresh(uuid: Uuid) -> Option<ShelfRecord>;
        shelf_set_state(uuid: Uuid, from: ShelfState, to: ShelfState) -> ();
        shelf_claim(shelf: ShelfId, node: NodeId) -> Claim;
        shelf_report(shelf: ShelfId, stats: ShelfStats) -> ();
        shelf_release(shelf: ShelfId) -> ();
        shelf_claims() -> Vec<ShelfId>;
        node_claim(node: NodeId, record: NodeRecord) -> Claim;
        node_report(node: NodeId, stats: NodeStats) -> ();
        compactor_claim() -> Claim;
        close() -> ();
    }

    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, Error> {
        self.store.config_get(key).await
    }

    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), Error> {
        self.store.config_set(key, value).await
    }
}
