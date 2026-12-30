use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::AUTO_REGISTER_SHELVES;
use crate::Claim;
use crate::ConfigKey;
use crate::ConfigValue;
use crate::Error;
use crate::Meta;
use crate::NewShelf;
use crate::NodeRecord;
use crate::NodeStats;
use crate::ShelfRecord;
use crate::ShelfState;
use crate::ShelfStats;
use crate::clock::now_ms;
use crate::encoding;
use crate::key;

/// A cluster state in memory, for tests. Clones are the same store.
#[derive(Clone, Debug, Default)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    records: BTreeMap<String, Record>,
    sessions: u64,
    away: bool,
}

#[derive(Debug)]
struct Record {
    value: Vec<u8>,
    /// The session it goes away with, if it does.
    session: Option<u64>,
}

impl MemoryStore {
    /// Makes an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Connects a process to the store, with a session of its own. Writes the
    /// default of every config that nobody has set, even while the store is away.
    pub fn connect(&self) -> MemoryMeta {
        let mut state = self.lock();
        state.sessions += 1;
        let session = state.sessions;
        let key = AUTO_REGISTER_SHELVES;
        if state.value(&key.key()).is_none() {
            state.put(key.key(), key.encode_default().into_bytes(), None);
        }
        MemoryMeta { store: self.clone(), session }
    }

    /// Makes every operation fail, or work again, as when the store can't be
    /// reached for a while. Claims stay.
    pub fn set_away(&self, away: bool) {
        self.lock().away = away;
    }

    /// Forgets everything, as a store that has lost its data.
    pub fn lose_data(&self) {
        self.lock().records.clear();
    }

    /// Returns the record of a node that some process has claimed.
    pub fn node(&self, node: NodeId) -> Option<NodeRecord> {
        self.read(&key::node_online(node), encoding::read::node)
    }

    /// Returns what a claimed node has reported.
    pub fn node_stats(&self, node: NodeId) -> Option<NodeStats> {
        self.read(&key::stats(&key::node_online(node)), encoding::read::node_stats)
    }

    /// Returns the node that has claimed the shelf.
    pub fn shelf_owner(&self, shelf: ShelfId) -> Option<NodeId> {
        self.read(&key::shelf_online(shelf), encoding::decode_shelf_online)
    }

    /// Returns what was reported about a claimed shelf.
    pub fn shelf_stats(&self, shelf: ShelfId) -> Option<ShelfStats> {
        self.read(&key::stats(&key::shelf_online(shelf)), encoding::read::shelf_stats)
    }

    fn read<T>(&self, key: &str, decode: impl Fn(&str, &[u8]) -> Result<T, Error>) -> Option<T> {
        let state = self.lock();
        state.value(key).map(|value| decode(key, value).expect("this module has encoded it"))
    }

    fn check(&self) -> Result<(), Error> {
        if self.lock().away { Err(Error::Unreachable("it is away".into())) } else { Ok(()) }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Every change is a single insert or removal, so a panic elsewhere
        // leaves nothing half done.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn value(&self, key: &str) -> Option<&[u8]> {
        self.records.get(key).map(|record| record.value.as_slice())
    }

    fn put(&mut self, key: String, value: Vec<u8>, session: Option<u64>) {
        self.records.insert(key, Record { value, session });
    }
}

/// The cluster state of a [`MemoryStore`], as one process sees it.
///
/// Clones are the same process. As with a real store, the claims of a process
/// that just stops stay until its session ends: [`Self::end_session`].
#[derive(Clone, Debug)]
pub struct MemoryMeta {
    store: MemoryStore,
    session: u64,
}

impl MemoryMeta {
    /// Drops everything the process has claimed, as when it ended or lost its
    /// connection for too long. It can claim again after that.
    pub fn end_session(&self) {
        self.store.lock().records.retain(|_, record| record.session != Some(self.session));
    }

    /// Writes a record that goes away with the session. Returns the value of
    /// the other process instead, if one has the key.
    fn claim(&self, key: String, value: Vec<u8>) -> Result<Claim, Vec<u8>> {
        let mut state = self.store.lock();
        match state.records.get(&key) {
            Some(record) if record.session != Some(self.session) => Err(record.value.clone()),
            Some(_) => Ok(Claim::Kept),
            None => {
                state.put(key, value, Some(self.session));
                Ok(Claim::New)
            }
        }
    }

    /// Writes stats next to a claim of this process.
    fn report(&self, claim: String, value: Vec<u8>) -> Result<(), Error> {
        let mut state = self.store.lock();
        match state.records.get(&claim) {
            Some(record) if record.session == Some(self.session) => {
                state.put(key::stats(&claim), value, Some(self.session));
                Ok(())
            }
            _ => Err(Error::NotClaimed { key: claim }),
        }
    }
}

impl Meta for MemoryMeta {
    async fn shelf_register(&self, shelf: NewShelf) -> Result<ShelfRecord, Error> {
        self.store.check()?;
        let mut state = self.store.lock();
        let key = key::shelf(shelf.uuid);
        if let Some(value) = state.value(&key) {
            return encoding::decode_shelf(&key, shelf.uuid, value);
        }
        let id = encoding::next_shelf_id(key::SHELF_SEQUENCE, state.value(key::SHELF_SEQUENCE))?;
        state.put(key::SHELF_SEQUENCE.to_owned(), encoding::encode_sequence(id), None);
        let record = ShelfRecord { id, state: ShelfState::Registered, created_ms: now_ms(), shelf };
        state.put(key, encoding::encode_shelf(&record), None);
        Ok(record)
    }

    async fn shelf_find(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        self.store.check()?;
        let state = self.store.lock();
        let key = key::shelf(uuid);
        state.value(&key).map(|value| encoding::decode_shelf(&key, uuid, value)).transpose()
    }

    async fn shelf_set_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error> {
        self.store.check()?;
        let mut store = self.store.lock();
        let key = key::shelf(uuid);
        let value = store.value(&key).ok_or(Error::UnknownShelf { uuid })?;
        let record = encoding::decode_shelf(&key, uuid, value)?;
        if record.state == to {
            return Ok(());
        }
        if record.state != from {
            return Err(Error::UnexpectedState { uuid, found: record.state });
        }
        store.put(key, encoding::encode_shelf(&ShelfRecord { state: to, ..record }), None);
        Ok(())
    }

    async fn shelf_claim(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error> {
        self.store.check()?;
        let key = key::shelf_online(shelf);
        match self.claim(key.clone(), encoding::encode_shelf_online(node)) {
            Ok(claim) => Ok(claim),
            Err(other) => {
                let node = encoding::decode_shelf_online(&key, &other)?;
                Err(Error::ShelfClaimed { shelf, node })
            }
        }
    }

    async fn shelf_report(&self, shelf: ShelfId, stats: ShelfStats) -> Result<(), Error> {
        self.store.check()?;
        self.report(key::shelf_online(shelf), encoding::encode_shelf_stats(stats))
    }

    async fn shelf_release(&self, shelf: ShelfId) -> Result<(), Error> {
        self.store.check()?;
        let claim = key::shelf_online(shelf);
        let mut state = self.store.lock();
        for key in [key::stats(&claim), claim] {
            if state.records.get(&key).is_some_and(|record| record.session == Some(self.session)) {
                state.records.remove(&key);
            }
        }
        Ok(())
    }

    async fn node_claim(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error> {
        self.store.check()?;
        self.claim(key::node_online(node), encoding::encode_node(record))
            .map_err(|_| Error::NodeClaimed { node })
    }

    async fn node_report(&self, node: NodeId, stats: NodeStats) -> Result<(), Error> {
        self.store.check()?;
        self.report(key::node_online(node), encoding::encode_node_stats(stats))
    }

    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, Error> {
        self.store.check()?;
        key.decode(self.store.lock().value(&key.key()))
    }

    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), Error> {
        self.store.check()?;
        self.store.lock().put(key.key(), value.to_string().into_bytes(), None);
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        self.store.check()?;
        self.end_session();
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/memory.rs"]
mod tests;
