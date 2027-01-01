use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob_meta::Claim;
use ouroblob_meta::Cluster;
use ouroblob_meta::CompactorStats;
use ouroblob_meta::ConfigKey;
use ouroblob_meta::ConfigValue;
use ouroblob_meta::Error;
use ouroblob_meta::MemoryKeys;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::Meta;
use ouroblob_meta::Namespaces;
use ouroblob_meta::NewShelf;
use ouroblob_meta::Node;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfRecord;
use ouroblob_meta::ShelfRecords;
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
    faults: Rc<StoreFaults>,
}

/// What can go wrong between a gateway and the store. It can change at any time.
#[derive(Debug, Default)]
pub struct StoreFaults {
    /// How likely each question and each answer gets lost.
    pub loss: Cell<f64>,
    /// Whether a write of a new record is sent again when its answer gets lost, although
    /// the record may be deleted by then. All other questions are.
    pub repeats_new: Cell<bool>,
}

impl LossyStore {
    /// Connects to a store.
    pub fn new(store: MemoryMeta, faults: Rc<StoreFaults>) -> Self {
        Self { store, faults }
    }

    async fn ask<T>(&self, question: impl AsyncFn() -> Result<T, Error>) -> Result<T, Error> {
        self.ask_with(true, question).await
    }

    async fn ask_with<T>(
        &self,
        may_repeat: bool,
        question: impl AsyncFn() -> Result<T, Error>,
    ) -> Result<T, Error> {
        let lost = |what: &str| Err(Error::Unreachable(format!("the {what} got lost").into()));
        sleep(Duration::from_micros(below(3000))).await;
        if chance(self.faults.loss.get()) {
            return lost("question");
        }
        let mut answer = question().await?;
        if chance(self.faults.loss.get()) {
            sleep(Duration::from_millis(below(200))).await;
            if !may_repeat || chance(0.5) {
                return lost("answer");
            }
            // The client asks again, and nobody knows that it did
            answer = question().await?;
        }
        sleep(Duration::from_micros(below(3000))).await;
        Ok(answer)
    }
}

impl Namespaces for LossyStore {
    type Keys = MemoryKeys;

    async fn namespace_list(&self) -> Result<Vec<Uuid>, Error> {
        self.ask(async || self.store.namespace_list().await).await
    }

    async fn namespace_keys(&self, namespace: Uuid) -> Result<Option<MemoryKeys>, Error> {
        self.ask(async || self.store.namespace_keys(namespace).await).await
    }

    async fn namespaces_are_whole(&self, namespaces: &BTreeSet<Uuid>) -> Result<bool, Error> {
        self.ask(async || self.store.namespaces_are_whole(namespaces).await).await
    }
}

impl Records for LossyStore {
    async fn record_get(&self, key: &str) -> Result<Option<StoredRecord>, Error> {
        self.ask(async || self.store.record_get(key).await).await
    }

    async fn record_get_dated(&self, key: &str) -> Result<Option<(StoredRecord, u64)>, Error> {
        self.ask(async || self.store.record_get_dated(key).await).await
    }

    async fn record_get_cached(&self, key: &str) -> Result<Option<Bytes>, Error> {
        self.ask(async || self.store.record_get_cached(key).await).await
    }

    fn record_known(&self, key: &str) -> Option<Bytes> {
        self.store.record_known(key)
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
        let may_repeat = expected.is_some() || self.faults.repeats_new.get();
        self.ask_with(may_repeat, async || self.store.record_put(key, value.clone(), expected).await).await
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

    async fn shelf_stats_list(&self) -> Result<Vec<(ShelfId, ShelfStats)>, Error> {
        self.ask(async || self.store.shelf_stats_list().await).await
    }

    async fn compactor_stats(&self) -> Result<Option<CompactorStats>, Error> {
        self.ask(async || self.store.compactor_stats().await).await
    }

    async fn store_time(&self) -> Result<u64, Error> {
        self.ask(async || self.store.store_time().await).await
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
        shelf_records() -> ShelfRecords;
        shelf_replace_state(uuid: Uuid, version: RecordVersion, to: ShelfState) -> bool;
        shelf_set_state(uuid: Uuid, from: ShelfState, to: ShelfState) -> ();
        shelf_claim(shelf: ShelfId, node: NodeId) -> Claim;
        shelf_report(shelf: ShelfId, stats: ShelfStats) -> ();
        shelf_release(shelf: ShelfId) -> ();
        shelf_claims() -> Vec<ShelfId>;
        node_claim(node: NodeId, record: NodeRecord) -> Claim;
        node_report(node: NodeId, stats: NodeStats) -> ();
        compactor_claim() -> Claim;
        compactor_report(stats: CompactorStats) -> ();
        close() -> ();
    }

    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, Error> {
        self.store.config_get(key).await
    }

    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), Error> {
        self.store.config_set(key, value).await
    }
}
