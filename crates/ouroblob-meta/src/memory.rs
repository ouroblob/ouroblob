use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::future::poll_fn;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;
use std::task::Poll;
use std::time::Instant;

use bytes::Bytes;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Claim;
use crate::Cluster;
use crate::CompactorStats;
use crate::ConfigKey;
use crate::ConfigValue;
use crate::Error;
use crate::MemoryKeys;
use crate::MemoryNamespace;
use crate::Meta;
use crate::Namespaces;
use crate::NewShelf;
use crate::Node;
use crate::NodeRecord;
use crate::NodeStats;
use crate::RecordVersion;
use crate::Records;
use crate::ShelfRecord;
use crate::ShelfRecords;
use crate::ShelfState;
use crate::ShelfStats;
use crate::StoredRecord;
use crate::clock::now_ms;
use crate::config;
use crate::encoding;
use crate::key;
use crate::marks::given_up_key;
use crate::meta_cache::Listening;
use crate::meta_cache::MetaCache;
use crate::meta_cache::Outcome;

/// A cluster state in memory, for tests. Clones are the same store.
#[derive(Clone, Debug, Default)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
}

/// What can go wrong with a write of [`Records`] in a [`MemoryStore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteFault {
    /// It is done, but the writer hears that the record isn't as expected. This is
    /// what happens when a reply is lost and the client sends the write again.
    Repeated,
    /// It isn't done, and the store is away from then on.
    Away,
}

#[derive(Debug, Default)]
struct State {
    records: BTreeMap<String, Record>,
    sessions: u64,
    /// How many writes there were.
    writes: i64,
    /// Each put of [`Records`] that isn't done yet has one more of it.
    on_the_way: Arc<()>,
    away: bool,
    /// The sessions that can't reach the store.
    away_sessions: HashSet<u64>,
    /// All writes of [`Records`], once somebody has to hear of them: the key, and the new
    /// version if the record wasn't deleted.
    changes: Option<Vec<(String, Option<i64>)>>,
    /// The next fault, and how many writes of [`Records`] go well before it.
    fault: Option<(usize, WriteFault)>,
    /// What its clock said at some time, and how far it is off since.
    clock: Option<(Instant, u64)>,
    clock_off_ms: i64,
    /// The namespaces of users, and whether each still has all that shows that it is whole.
    namespaces: BTreeMap<Uuid, (MemoryNamespace, bool)>,
}

/// What a [`MemoryStore`] had at some time: see [`MemoryStore::snapshot`].
#[derive(Clone, Debug)]
pub struct StoreSnapshot {
    records: BTreeMap<String, Record>,
    writes: i64,
}

#[derive(Clone, Debug)]
struct Record {
    value: Vec<u8>,
    /// The session it goes away with, if it does.
    session: Option<u64>,
    /// The number of the write it is from.
    version: RecordVersion,
    /// When that was, by the clock of the store.
    written_ms: u64,
}

impl Record {
    fn stored(&self, key: &str) -> StoredRecord {
        StoredRecord {
            key: key.to_owned(),
            value: Bytes::copy_from_slice(&self.value),
            version: self.version,
        }
    }
}

impl MemoryStore {
    /// Makes an empty store, whose clock is right.
    pub fn new() -> Self {
        let store = Self::default();
        store.time_ms();
        store
    }

    /// Connects a process to the store, with a session of its own. Writes the
    /// default of every config that nobody has set, even while the store is away.
    pub fn connect(&self) -> MemoryMeta {
        let mut state = self.lock();
        state.sessions += 1;
        let session = state.sessions;
        for (key, value) in config::defaults() {
            if state.value(&key).is_none() {
                state.put(key, value.into_bytes(), None);
            }
        }
        MemoryMeta { store: self.clone(), session, memory: None }
    }

    /// Like [`Self::connect`], but the process remembers records. It hears of the changes by
    /// others only when it is told to: see [`MemoryMeta::hear`].
    pub fn connect_with(&self, cache: MetaCache) -> MemoryMeta {
        let heard = self.lock().changes.get_or_insert_default().len();
        let listening = cache.listen();
        if let Some(listening) = &listening {
            listening.set_on(true);
        }
        let memory = Memory { cache, heard: heard.into(), _listening: listening };
        MemoryMeta { memory: Some(Arc::new(memory)), ..self.connect() }
    }

    /// Returns what its clock says, in milliseconds since 1970. It goes on whatever happens to
    /// those of others.
    pub fn time_ms(&self) -> u64 {
        self.lock().time_ms()
    }

    /// Puts its clock so far ahead, or back.
    pub fn set_clock_off(&self, ms: i64) {
        self.lock().clock_off_ms = ms;
    }

    /// Makes every operation fail, or work again, as when the store can't be
    /// reached for a while. Claims stay.
    pub fn set_away(&self, away: bool) {
        self.lock().away = away;
    }

    /// Whether somebody has sent a put of [`Records`] that isn't done yet.
    pub fn is_writing(&self) -> bool {
        Arc::strong_count(&self.lock().on_the_way) > 1
    }

    /// Makes a write of [`Records`] go wrong, after so many that go well.
    pub fn fail_write(&self, after: usize, fault: WriteFault) {
        self.lock().fault = Some((after, fault));
    }

    /// Returns whether a fault that was set is still to come, and forgets it.
    pub fn clear_fault(&self) -> bool {
        self.lock().fault.take().is_some()
    }

    /// Lets the keys of a namespace of users have data in the cluster.
    pub fn add_namespace(&self, id: Uuid, namespace: MemoryNamespace) {
        self.lock().namespaces.insert(id, (namespace, true));
    }

    /// Forgets a namespace of users, which was given up or whose record is lost.
    pub fn forget_namespace(&self, id: Uuid) {
        self.lock().namespaces.remove(&id);
    }

    /// Says whether a namespace of users has all that shows that it has lost nothing.
    pub fn set_namespace_whole(&self, id: Uuid, is_whole: bool) {
        if let Some((_, whole)) = self.lock().namespaces.get_mut(&id) {
            *whole = is_whole;
        }
    }

    /// Forgets everything, as a store that has lost its data.
    pub fn lose_data(&self) {
        self.lock().records.clear();
    }

    /// Forgets all that is on the same shard as this key, as if it had so many shards and this
    /// one came back empty. Claims stay, as they would be there again soon.
    pub fn lose_shard(&self, key: &str, shards: u64) {
        let shard = |key: &str| {
            let mut hasher = DefaultHasher::new();
            key.hash(&mut hasher);
            hasher.finish() % shards
        };
        self.lock().records.retain(|other, record| record.session.is_some() || shard(other) != shard(key));
    }

    /// Has again what it had then and hasn't any more, as after [`Self::lose_shard`] when the shard
    /// is brought back.
    pub fn put_back(&self, snapshot: &StoreSnapshot) {
        let mut state = self.lock();
        for (key, record) in &snapshot.records {
            state.records.entry(key.clone()).or_insert_with(|| record.clone());
        }
    }

    /// Returns what it has now, as a copy of the disk of a real store.
    pub fn snapshot(&self) -> StoreSnapshot {
        let state = self.lock();
        StoreSnapshot { records: state.records.clone(), writes: state.writes }
    }

    /// Has what it had then, and nothing that came later. Versions are given out a second time.
    /// The claims of that time are gone, as nobody has kept their sessions alive.
    pub fn restore(&self, snapshot: &StoreSnapshot) {
        let mut state = self.lock();
        state.records.clone_from(&snapshot.records);
        state.records.retain(|_, record| record.session.is_none());
        state.writes = snapshot.writes;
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
        self.read(&key::stats(&key::shelf_online(shelf)), encoding::decode_shelf_stats)
    }

    fn read<T>(&self, key: &str, decode: impl Fn(&str, &[u8]) -> Result<T, Error>) -> Option<T> {
        let state = self.lock();
        state.value(key).map(|value| decode(key, value).expect("this module has encoded it"))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Every change is a single insert or removal, so a panic elsewhere
        // leaves nothing half done.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    /// Returns the fault that the write has that is about to be done.
    fn next_fault(&mut self) -> Option<WriteFault> {
        let (after, fault) = self.fault.take()?;
        if after > 0 {
            self.fault = Some((after - 1, fault));
            return None;
        }
        self.away = fault == WriteFault::Away;
        Some(fault)
    }

    fn time_ms(&mut self) -> u64 {
        let (at, ms) = *self.clock.get_or_insert_with(|| (Instant::now(), now_ms()));
        (ms + at.elapsed().as_millis() as u64).saturating_add_signed(self.clock_off_ms)
    }

    fn value(&self, key: &str) -> Option<&[u8]> {
        self.records.get(key).map(|record| record.value.as_slice())
    }

    fn put(&mut self, key: String, value: Vec<u8>, session: Option<u64>) -> RecordVersion {
        self.writes += 1;
        let version = RecordVersion(self.writes);
        let written_ms = self.time_ms();
        self.records.insert(key, Record { value, session, version, written_ms });
        version
    }

    fn stored(&self, key: &str) -> Option<StoredRecord> {
        self.records.get(key).map(|record| record.stored(key))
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
    /// Nothing if it remembers no records.
    memory: Option<Arc<Memory>>,
}

#[derive(Debug)]
struct Memory {
    cache: MetaCache,
    /// How many changes it has heard of.
    heard: AtomicUsize,
    _listening: Option<Listening>,
}

impl MemoryMeta {
    /// Hears of the next changes by any process, up to `count`, in their order. Returns how
    /// many there were.
    pub fn hear(&self, count: usize) -> usize {
        let Some(memory) = &self.memory else { return 0 };
        let state = self.store.lock();
        let changes = state.changes.iter().flatten().skip(memory.heard.load(Relaxed)).take(count);
        let count = changes.map(|(key, version)| memory.cache.note_changed(key, *version)).count();
        memory.heard.fetch_add(count, Relaxed);
        count
    }

    /// Reads a record from the store itself.
    async fn get(&self, key: &str) -> Result<Option<StoredRecord>, Error> {
        wait_a_turn().await;
        self.check()?;
        let found = self.store.lock().stored(key);
        if self.memory.is_some() {
            // Something may change before it has the answer
            wait_a_turn().await;
        }
        Ok(found)
    }

    /// Drops everything the process has claimed, as when it ended or lost its
    /// connection for too long. It can claim again after that.
    pub fn end_session(&self) {
        self.store.lock().records.retain(|_, record| record.session != Some(self.session));
    }

    /// Makes every operation of this process fail, or work again, as when only this one
    /// can't reach the store.
    pub fn set_away(&self, away: bool) {
        let mut state = self.store.lock();
        if away {
            state.away_sessions.insert(self.session);
        } else {
            state.away_sessions.remove(&self.session);
        }
    }

    fn check(&self) -> Result<(), Error> {
        let state = self.store.lock();
        let is_away = state.away || state.away_sessions.contains(&self.session);
        if is_away { Err(away()) } else { Ok(()) }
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
        self.check()?;
        let mut state = self.store.lock();
        let key = key::shelf(shelf.uuid);
        if let Some(value) = state.value(&key) {
            return encoding::decode_shelf(&key, shelf.uuid, value);
        }
        let has = |start: &str, end: &str| {
            let mut records = state.records.range(start.to_owned()..end.to_owned());
            records.any(|(_, record)| !record.value.is_empty())
        };
        if state.value(key::SHELF_SEQUENCE).is_none()
            && (has(key::SHELVES, key::SHELVES_END)
                || has(key::GUARDS, key::GUARDS_END)
                || has(key::EVEN_GUARDS, key::EVEN_GUARDS_END))
        {
            return Err(Error::SequenceLost);
        }
        let id = encoding::next_shelf_id(key::SHELF_SEQUENCE, state.value(key::SHELF_SEQUENCE))?;
        state.put(key::SHELF_SEQUENCE.to_owned(), encoding::encode_sequence(id), None);
        let record = ShelfRecord { id, state: ShelfState::Registered, created_ms: now_ms(), shelf };
        state.put(key, encoding::encode_shelf(&record, &[]), None);
        Ok(record)
    }

    async fn shelf_find(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        self.check()?;
        let state = self.store.lock();
        let key = key::shelf(uuid);
        state.value(&key).map(|value| encoding::decode_shelf(&key, uuid, value)).transpose()
    }

    async fn shelf_find_fresh(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        self.shelf_find(uuid).await
    }

    async fn shelf_records(&self) -> Result<ShelfRecords, Error> {
        self.check()?;
        let state = self.store.lock();
        let found = state.records.range(key::SHELVES.to_owned()..key::SHELVES_END.to_owned());
        let mut shelves = ShelfRecords::default();
        for (key, record) in found {
            match encoding::decode_shelf_record(key, &record.value) {
                Ok(shelf) => shelves.found.push((shelf, record.version)),
                Err(error) => shelves.damaged.push(error),
            }
        }
        shelves.found.sort_by_key(|(shelf, _)| shelf.id);
        Ok(shelves)
    }

    async fn shelf_set_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error> {
        self.check()?;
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
        let value = encoding::encode_shelf(&ShelfRecord { state: to, ..record }, value);
        store.put(key, value, None);
        Ok(())
    }

    async fn shelf_replace_state(
        &self,
        uuid: Uuid,
        version: RecordVersion,
        to: ShelfState,
    ) -> Result<bool, Error> {
        self.check()?;
        let mut store = self.store.lock();
        let key = key::shelf(uuid);
        let found = store.records.get(&key).ok_or(Error::UnknownShelf { uuid })?;
        if found.version != version {
            return Ok(false);
        }
        let record = ShelfRecord { state: to, ..encoding::decode_shelf(&key, uuid, &found.value)? };
        let value = encoding::encode_shelf(&record, &found.value);
        store.put(key, value, None);
        Ok(true)
    }

    async fn shelf_claim(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error> {
        self.check()?;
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
        self.check()?;
        self.report(key::shelf_online(shelf), encoding::encode_shelf_stats(stats))
    }

    async fn shelf_release(&self, shelf: ShelfId) -> Result<(), Error> {
        self.check()?;
        let claim = key::shelf_online(shelf);
        let mut state = self.store.lock();
        for key in [key::stats(&claim), claim] {
            if state.records.get(&key).is_some_and(|record| record.session == Some(self.session)) {
                state.records.remove(&key);
            }
        }
        Ok(())
    }

    async fn shelf_claims(&self) -> Result<Vec<ShelfId>, Error> {
        self.check()?;
        let state = self.store.lock();
        let ours = state.records.iter().filter(|(_, record)| record.session == Some(self.session));
        Ok(ours.filter_map(|(key, _)| key::online_shelf(key)).collect())
    }

    async fn node_claim(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error> {
        self.check()?;
        self.claim(key::node_online(node), encoding::encode_node(record))
            .map_err(|_| Error::NodeClaimed { node })
    }

    async fn node_report(&self, node: NodeId, stats: NodeStats) -> Result<(), Error> {
        self.check()?;
        self.report(key::node_online(node), encoding::encode_node_stats(stats))
    }

    async fn compactor_claim(&self) -> Result<Claim, Error> {
        self.check()?;
        self.claim(key::COMPACTOR.to_owned(), encoding::encode_compactor())
            .map_err(|_| Error::CompactorClaimed)
    }

    async fn compactor_report(&self, stats: CompactorStats) -> Result<(), Error> {
        self.check()?;
        let value = encoding::encode_compactor_stats(stats);
        self.store.lock().put(key::COMPACTOR_STATS.to_owned(), value, None);
        Ok(())
    }

    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, Error> {
        self.check()?;
        key.decode(self.store.lock().value(&key.key()))
    }

    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), Error> {
        self.check()?;
        self.store.lock().put(key.key(), value.to_string().into_bytes(), None);
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        self.check()?;
        self.end_session();
        Ok(())
    }
}

impl Cluster for MemoryMeta {
    async fn node_list(&self) -> Result<Vec<Node>, Error> {
        let records = self.record_scan(key::NODES, key::NODES_END, usize::MAX).await?;
        encoding::decode_nodes(&encoding::encode_list(records))
    }

    async fn shelf_owner(&self, shelf: ShelfId) -> Result<Option<NodeId>, Error> {
        self.check()?;
        Ok(self.store.shelf_owner(shelf))
    }

    async fn shelf_list(&self) -> Result<Vec<(ShelfId, NodeId)>, Error> {
        let records = self.record_scan(key::SHELVES_ONLINE, key::SHELVES_ONLINE_END, usize::MAX).await?;
        encoding::decode_shelves_online(&records)
    }

    async fn shelf_stats_list(&self) -> Result<Vec<(ShelfId, ShelfStats)>, Error> {
        let records = self.record_scan(key::SHELVES_ONLINE, key::SHELVES_ONLINE_END, usize::MAX).await?;
        encoding::decode_shelves_stats(&records)
    }

    async fn compactor_stats(&self) -> Result<Option<CompactorStats>, Error> {
        let key = key::COMPACTOR_STATS;
        let found = self.record_get(key).await?;
        found.map(|found| encoding::decode_compactor_stats(key, &found.value)).transpose()
    }

    async fn store_time(&self) -> Result<u64, Error> {
        wait_a_turn().await;
        self.check()?;
        Ok(self.store.time_ms())
    }
}

impl Namespaces for MemoryMeta {
    type Keys = MemoryKeys;

    async fn namespace_list(&self) -> Result<Vec<Uuid>, Error> {
        self.check()?;
        Ok(self.store.lock().namespaces.keys().copied().collect())
    }

    async fn namespace_keys(&self, namespace: Uuid) -> Result<Option<MemoryKeys>, Error> {
        self.check()?;
        let state = self.store.lock();
        Ok(state.namespaces.get(&namespace).map(|(namespace, _)| namespace.connect("the cluster")))
    }

    async fn namespaces_are_whole(&self, namespaces: &BTreeSet<Uuid>) -> Result<bool, Error> {
        self.check()?;
        let state = self.store.lock();
        Ok(namespaces.iter().all(|id| match state.namespaces.get(id) {
            Some((_, is_whole)) => *is_whole,
            None => state.value(&given_up_key(*id)).is_some(),
        }))
    }
}

impl Records for MemoryMeta {
    async fn record_get(&self, key: &str) -> Result<Option<StoredRecord>, Error> {
        match &self.memory {
            Some(memory) => memory.cache.read_now(key, async || self.get(key).await).await,
            None => self.get(key).await,
        }
    }

    async fn record_get_dated(&self, key: &str) -> Result<Option<(StoredRecord, u64)>, Error> {
        wait_a_turn().await;
        self.check()?;
        let state = self.store.lock();
        Ok(state.records.get(key).map(|record| (record.stored(key), record.written_ms)))
    }

    async fn record_get_cached(&self, key: &str) -> Result<Option<Bytes>, Error> {
        let found = match &self.memory {
            Some(memory) => memory.cache.read(key, async || self.get(key).await).await?,
            None => self.get(key).await?,
        };
        Ok(found.map(|record| record.value))
    }

    fn record_known(&self, key: &str) -> Option<Bytes> {
        self.memory.as_ref()?.cache.known(key).map(|record| record.value)
    }

    fn record_forget(&self, key: &str) {
        if let Some(memory) = &self.memory {
            memory.cache.note_changed(key, None);
        }
    }

    async fn record_put(
        &self,
        key: &str,
        value: Vec<u8>,
        expected: Option<RecordVersion>,
    ) -> Result<Option<RecordVersion>, Error> {
        let write = self.memory.as_ref().map(|memory| memory.cache.begin(key, false));
        let on_the_way = self.store.lock().on_the_way.clone();
        wait_a_turn().await;
        drop(on_the_way);
        self.check()?;
        let written = Bytes::from(value.clone());
        let version = {
            let mut state = self.store.lock();
            let fault = state.next_fault();
            if fault == Some(WriteFault::Away) {
                return Err(away());
            }
            let found = state.records.get(key).map(|record| record.version);
            let version = (found == expected).then(|| state.put(key.to_owned(), value, None));
            if let (Some(version), Some(changes)) = (version, &mut state.changes) {
                changes.push((key.to_owned(), Some(version.0)));
            }
            version.filter(|_| fault.is_none())
        };
        if self.memory.is_some() {
            wait_a_turn().await;
        }
        if let (Some(write), Some(version)) = (write, version) {
            write.end(Outcome::Is(&StoredRecord { key: key.to_owned(), value: written, version }));
        }
        Ok(version)
    }

    async fn record_delete(&self, key: &str, expected: RecordVersion) -> Result<bool, Error> {
        let _write = self.memory.as_ref().map(|memory| memory.cache.begin(key, false));
        wait_a_turn().await;
        self.check()?;
        let is_deleted = {
            let mut state = self.store.lock();
            let fault = state.next_fault();
            if fault == Some(WriteFault::Away) {
                return Err(away());
            }
            let found = state.records.get(key).is_some_and(|record| record.version == expected);
            if found {
                state.records.remove(key);
                if let Some(changes) = &mut state.changes {
                    changes.push((key.to_owned(), None));
                }
            }
            found && fault.is_none()
        };
        if self.memory.is_some() {
            wait_a_turn().await;
        }
        Ok(is_deleted)
    }

    async fn record_scan(&self, start: &str, end: &str, limit: usize) -> Result<Vec<StoredRecord>, Error> {
        wait_a_turn().await;
        self.check()?;
        let state = self.store.lock();
        let from_start = state.records.range(start.to_owned()..);
        let in_range = from_start.take_while(|(key, _)| key.as_str() < end).take(limit);
        let found: Vec<_> = in_range.map(|(key, record)| record.stored(key)).collect();
        if let Some(memory) = &self.memory {
            memory.cache.note_listed(start, end, limit, &found);
        }
        Ok(found)
    }
}

fn away() -> Error {
    Error::Unreachable("it is away".into())
}

/// Lets other tasks go first, as if the store took a while to answer.
pub(crate) async fn wait_a_turn() {
    let mut waited = false;
    poll_fn(|context| {
        if waited {
            return Poll::Ready(());
        }
        waited = true;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

#[cfg(test)]
#[path = "tests/memory.rs"]
mod tests;
