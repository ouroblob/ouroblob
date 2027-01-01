//! A write that is done, but whose answer is lost, while another process goes on.
//! `catalog_tests!` runs it on each implementation.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::pin::Pin;
use std::rc::Rc;

use bytes::Bytes;
use ouroblob_meta::Claim;
use ouroblob_meta::CompactorStats;
use ouroblob_meta::ConfigKey;
use ouroblob_meta::ConfigValue;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::Meta;
use ouroblob_meta::Namespaces;
use ouroblob_meta::NewShelf;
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

/// How the writer hears of a write whose answer is lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lost {
    /// As an error of the store.
    Error,
    /// As an error of the store, which can't be reached for the next read either.
    Away,
    /// As a record that isn't as expected, since the client has sent it again.
    Repeated,
    /// Nothing is lost: the other process is just faster, also with a delete.
    Overtaken,
}

/// What another process does before the writer goes on.
type Meanwhile = Pin<Box<dyn Future<Output = ()>>>;

/// The write whose answer is lost: the prefix of its key, how, and what happens then.
type Next = (&'static str, Lost, Meanwhile);

/// A store that loses the answer to the next write of a record whose key starts with
/// a prefix.
#[derive(Clone)]
pub(crate) struct Lossy<S> {
    store: S,
    next: Rc<RefCell<Option<Next>>>,
    /// Whether the next read fails.
    away: Rc<Cell<bool>>,
    /// A record that has changed since it was remembered.
    stale: Rc<RefCell<Option<StoredRecord>>>,
}

impl<S> Lossy<S> {
    pub(crate) fn new(store: S) -> Self {
        Self { store, next: Rc::default(), away: Rc::default(), stale: Rc::default() }
    }

    pub(crate) fn lose(
        &self,
        prefix: &'static str,
        lost: Lost,
        meanwhile: impl Future<Output = ()> + 'static,
    ) {
        *self.next.borrow_mut() = Some((prefix, lost, Box::pin(meanwhile)));
    }

    /// Remembers a record like this, whatever there is now.
    pub(crate) fn remember(&self, stale: StoredRecord) {
        *self.stale.borrow_mut() = Some(stale);
    }

    /// Lets the other process go first, if it is to overtake this change.
    async fn overtake(&self, key: &str) {
        let is_next = |(prefix, lost, _): &mut Next| *lost == Lost::Overtaken && key.starts_with(*prefix);
        let next = self.next.borrow_mut().take_if(is_next);
        if let Some((_, _, meanwhile)) = next {
            meanwhile.await;
        }
    }

    /// Returns whether the answer is still to be lost.
    pub(crate) fn is_waiting(&self) -> bool {
        self.next.borrow().is_some()
    }
}

impl<S: Namespaces> Namespaces for Lossy<S> {
    type Keys = S::Keys;

    async fn namespace_list(&self) -> Result<Vec<Uuid>, MetaError> {
        self.store.namespace_list().await
    }

    async fn namespace_keys(&self, namespace: Uuid) -> Result<Option<S::Keys>, MetaError> {
        self.store.namespace_keys(namespace).await
    }

    async fn namespaces_are_whole(&self, namespaces: &BTreeSet<Uuid>) -> Result<bool, MetaError> {
        self.store.namespaces_are_whole(namespaces).await
    }
}

impl<S: Records> Records for Lossy<S> {
    async fn record_get(&self, key: &str) -> Result<Option<StoredRecord>, MetaError> {
        if self.away.take() {
            return Err(away());
        }
        self.store.record_get(key).await
    }

    async fn record_get_dated(&self, key: &str) -> Result<Option<(StoredRecord, u64)>, MetaError> {
        self.store.record_get_dated(key).await
    }

    async fn record_get_cached(&self, key: &str) -> Result<Option<Bytes>, MetaError> {
        if let Some(stale) = self.stale.borrow().as_ref().filter(|stale| stale.key == key) {
            return Ok(Some(stale.value.clone()));
        }
        self.store.record_get_cached(key).await
    }

    fn record_known(&self, key: &str) -> Option<Bytes> {
        self.store.record_known(key)
    }

    fn record_forget(&self, key: &str) {
        self.stale.borrow_mut().take_if(|stale| stale.key == key);
        self.store.record_forget(key);
    }

    async fn record_put(
        &self,
        key: &str,
        value: Vec<u8>,
        expected: Option<RecordVersion>,
    ) -> Result<Option<RecordVersion>, MetaError> {
        self.overtake(key).await;
        let result = self.store.record_put(key, value, expected).await;
        let next = self.next.borrow_mut().take_if(|(prefix, ..)| key.starts_with(*prefix));
        let Some((_, lost, meanwhile)) = next else { return result };
        assert!(result?.is_some(), "it is done");
        meanwhile.await;
        match lost {
            Lost::Error => Err(away()),
            Lost::Away => {
                self.away.set(true);
                Err(away())
            }
            Lost::Repeated => Ok(None),
            Lost::Overtaken => unreachable!("it was before the write"),
        }
    }

    async fn record_delete(&self, key: &str, expected: RecordVersion) -> Result<bool, MetaError> {
        self.overtake(key).await;
        self.store.record_delete(key, expected).await
    }

    async fn record_scan(
        &self,
        start: &str,
        end: &str,
        limit: usize,
    ) -> Result<Vec<StoredRecord>, MetaError> {
        self.store.record_scan(start, end, limit).await
    }
}

fn away() -> MetaError {
    MetaError::Unreachable("it is away".into())
}

/// Hands the operations on to the store.
macro_rules! hand_on {
    ($($name:ident($($arg:ident: $type:ty),*) -> $result:ty;)+) => {
        $(async fn $name(&self, $($arg: $type),*) -> Result<$result, MetaError> {
            self.store.$name($($arg),*).await
        })+
    };
}

impl<S: Meta> Meta for Lossy<S> {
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

    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, MetaError> {
        self.store.config_get(key).await
    }

    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), MetaError> {
        self.store.config_set(key, value).await
    }
}
