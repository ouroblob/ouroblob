use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use ::oxia::ComparisonType;
use ::oxia::GetResult;
use ::oxia::Notification;
use ::oxia::OxiaClient;
use ::oxia::OxiaError;
use ::oxia::Version;
use bytes::Bytes;
use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream::LocalBoxStream;
use ouroblob_types::Uuid;
use prost::Message;

use crate::Error;
use crate::KeyOrder;
use crate::MetaCache;
use crate::OxiaOptions;
use crate::RecordVersion;
use crate::Records;
use crate::StoredRecord;
use crate::encoding::invalid;
use crate::keys::Deleted;
use crate::keys::Expected;
use crate::keys::HIDDEN;
use crate::keys::HIDDEN_END;
use crate::keys::KeyChange;
use crate::keys::KeyPlace;
use crate::keys::KeyPut;
use crate::keys::KeyRecord;
use crate::keys::KeyVersion;
use crate::keys::Keys;
use crate::keys::Nearest;
use crate::keys::around_hidden;
use crate::meta_cache::Outcome;
use crate::oxia::connect;
use crate::oxia::listen;
use crate::oxia::store;

/// Comes after all keys of an index, in both orders: no level of the hierarchical one is higher.
/// Oxia takes an empty end of a range as none, but not in an index.
fn index_end(order: KeyOrder) -> String {
    match order {
        KeyOrder::Natural => "\u{10ffff}".repeat(16),
        KeyOrder::Hierarchical => "/".repeat(1 << 15),
    }
}

/// A hidden key, only written to find out how a namespace is sorted.
const PROBE: &str = "__ouroblob/order";

/// How long to wait for a new session once the old one has ended, and how often to look.
const SESSION_WAIT: Duration = Duration::from_secs(30);
const SESSION_LOOK: Duration = Duration::from_millis(500);
/// How often to ask again for a namespace that isn't there.
const GONE_LOOK: Duration = Duration::from_secs(5);

/// The keys of users, in a namespace of Oxia.
#[derive(Clone, Debug)]
pub struct OxiaKeys {
    client: OxiaClient,
    order: KeyOrder,
    identity: Rc<str>,
    cache: MetaCache,
    /// The task that tells the cache what has changed, until this is closed or the last clone is
    /// gone. Without it, nothing is remembered.
    listener: Rc<RefCell<Option<JoinHandle<()>>>>,
    is_closed: Rc<Cell<bool>>,
}

/// Forgets everything when it is dropped.
struct Forget<'a>(&'a MetaCache);

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        self.0.clear();
    }
}

/// A key as it is remembered.
#[derive(Clone, PartialEq, Message)]
struct Remembered {
    #[prost(bytes = "bytes", tag = "1")]
    value: Bytes,
    #[prost(int64, tag = "2")]
    modifications: i64,
    #[prost(uint64, tag = "3")]
    created_ms: u64,
    #[prost(uint64, tag = "4")]
    modified_ms: u64,
    #[prost(int64, optional, tag = "5")]
    session: Option<i64>,
    #[prost(string, optional, tag = "6")]
    identity: Option<String>,
}

/// Returns what a key is remembered under. The few with a 0 byte aren't.
fn cache_key(key: &str, partition: Option<&str>) -> Option<String> {
    let parts = [Some(key), partition];
    let has_zero = parts.iter().flatten().any(|part| part.contains('\0'));
    (!has_zero).then(|| parts.into_iter().flatten().collect::<Vec<_>>().join("\0"))
}

fn remember(cache_key: &str, value: Bytes, version: &KeyVersion) -> StoredRecord {
    let KeyVersion { id, modifications, created_ms, modified_ms, session, identity } = version.clone();
    let remembered = Remembered { value, modifications, created_ms, modified_ms, session, identity };
    StoredRecord {
        key: cache_key.to_owned(),
        value: remembered.encode_to_vec().into(),
        version: RecordVersion(id),
    }
}

impl OxiaKeys {
    /// Connects to the namespace that the options name. Whoever sees its keys that go away with a
    /// session finds `identity` there, or a random one.
    ///
    /// # Errors
    ///
    /// When Oxia can't be reached or doesn't have the namespace.
    pub async fn connect(options: OxiaOptions, identity: Option<String>) -> Result<Self, Error> {
        Self::connect_to(options, identity, MetaCache::new(0)).await
    }

    /// Like [`connect`](Self::connect), but remembers the keys that it reads until they change. All
    /// threads of a process should share the cache, but only for the same namespace: then each sees
    /// at once what the others have written.
    ///
    /// # Errors
    ///
    /// When Oxia can't be reached or doesn't have the namespace.
    pub async fn connect_with(
        options: OxiaOptions,
        identity: Option<String>,
        cache: MetaCache,
    ) -> Result<Self, Error> {
        let keys = Self::connect_to(options, identity, cache).await?;
        let listener = spawn(listen(keys.client.clone(), keys.cache.clone()));
        keys.listener.replace(Some(listener));
        Ok(keys)
    }

    /// Like [`connect`](Self::connect), but returns nothing if Oxia says for all of this time that it
    /// doesn't have the namespace, while it reads from another one. An Oxia that has just started
    /// doesn't have any for a moment.
    ///
    /// # Errors
    ///
    /// When Oxia can't be reached at some time.
    pub async fn connect_or_gone(
        ours: &impl Records,
        options: OxiaOptions,
        time: Duration,
    ) -> Result<Option<Self>, Error> {
        let started = Instant::now();
        loop {
            match Self::connect(options.clone(), None).await {
                Err(Error::NoNamespace { .. }) => {}
                result => return result.map(Some),
            }
            ours.record_get(&crate::CLUSTER_FORMAT.key()).await?;
            if started.elapsed() >= time {
                return Ok(None);
            }
            sleep(GONE_LOOK).await;
        }
    }

    async fn connect_to(
        options: OxiaOptions,
        identity: Option<String>,
        cache: MetaCache,
    ) -> Result<Self, Error> {
        let identity = identity.unwrap_or_else(|| Uuid::new_v4().to_string());
        let client = connect(options, identity.clone()).await?;
        match client.put(PROBE, "").expected_record_not_exists().await {
            Ok(_) | Err(OxiaError::UnexpectedVersionId) => {}
            Err(error) => return Err(store(error)),
        }
        // Oxia doesn't tell it, but by its bytes, this range would end before it starts
        let found = client.list("__ouroblob0", HIDDEN_END).await.map_err(store)?;
        let is_hierarchical = found.iter().any(|key| key == PROBE);
        let order = if is_hierarchical { KeyOrder::Hierarchical } else { KeyOrder::Natural };
        let (listener, is_closed) = Default::default();
        Ok(Self { client, order, identity: identity.into(), cache, listener, is_closed })
    }

    /// Returns what tells this client's sessions from those of others.
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// Oxia's client can't tell whether a write was sent before it was closed.
    fn check_open(&self) -> Result<(), Error> {
        if self.is_closed.get() { Err(Error::Closed) } else { Ok(()) }
    }

    /// Reads a key from Oxia, as it is to be remembered.
    async fn get_real(
        &self,
        key: &str,
        partition: Option<&str>,
        cache_key: &str,
    ) -> Result<Option<StoredRecord>, Error> {
        let mut get = self.client.get(key);
        if let Some(partition) = partition {
            get = get.partition_key(partition);
        }
        match get.await {
            Ok(found) => {
                let KeyRecord { value, version, .. } = record(found);
                Ok(Some(remember(cache_key, value, &version)))
            }
            Err(OxiaError::KeyNotFound) => Ok(None),
            Err(error) => Err(store(error)),
        }
    }
}

/// Returns a key that was remembered.
fn remembered(key: &str, stored: StoredRecord) -> Result<KeyRecord, Error> {
    let Remembered { value, modifications, created_ms, modified_ms, session, identity } =
        Remembered::decode(stored.value).map_err(|error| invalid(key, error.to_string()))?;
    let version =
        KeyVersion { id: stored.version.0, modifications, created_ms, modified_ms, session, identity };
    Ok(KeyRecord { key: key.to_owned(), value, version, index_key: None })
}

impl Keys for OxiaKeys {
    fn order(&self) -> KeyOrder {
        self.order
    }

    async fn put(&self, put: KeyPut) -> Result<Option<(String, KeyVersion)>, Error> {
        self.check_open()?;
        let KeyPut { key, value, expected, partition, steps, indexes, is_ephemeral } = put;
        let started = Instant::now();
        // Nobody knows the name of one that gets numbers yet
        let cache_key = cache_key(&key, partition.as_deref()).filter(|_| steps.is_empty());
        let write = cache_key.as_deref().map(|cache_key| (cache_key, self.cache.begin(cache_key, false)));
        let result = loop {
            let mut put = self.client.put(key.as_str(), value.clone());
            put = match expected {
                Expected::Any => put,
                Expected::Absent => put.expected_record_not_exists(),
                Expected::Version(id) => put.expected_version_id(id),
            };
            if let Some(partition) = &partition {
                put = put.partition_key(partition);
            }
            if !steps.is_empty() {
                put = put.sequence_key_deltas(steps.clone());
            }
            for (name, key) in &indexes {
                put = put.secondary_index(name, key);
            }
            if is_ephemeral {
                put = put.ephemeral();
            }
            match put.await {
                // The client starts a new one once it has noticed
                Err(OxiaError::SessionExpired) if started.elapsed() < SESSION_WAIT => {
                    sleep(SESSION_LOOK).await
                }
                result => break result,
            }
        };
        match result {
            Ok(put) => {
                let version = version(put.version);
                if let Some((cache_key, write)) = write {
                    write.end(Outcome::Is(&remember(cache_key, value, &version)));
                }
                Ok(Some((put.key, version)))
            }
            Err(OxiaError::UnexpectedVersionId) => Ok(None),
            // If an earlier try was done, it has gone away with that session. But then the value is gone,
            // too, that it has replaced
            Err(error @ OxiaError::SessionExpired) if expected == Expected::Absent || !steps.is_empty() => {
                Err(Error::NotDone(Box::new(error)))
            }
            Err(error @ (OxiaError::RequestTooLarge | OxiaError::InvalidArgument(_))) => {
                Err(Error::Refused(Box::new(error)))
            }
            Err(error) => Err(store(error)),
        }
    }

    async fn get(&self, key: &str, nearest: Nearest, place: &KeyPlace) -> Result<Option<KeyRecord>, Error> {
        self.check_open()?;
        let partition = place.partition.as_deref();
        if nearest == Nearest::Equal
            && place.index.is_none()
            && let Some(cache_key) = cache_key(key, partition)
        {
            let real = async || self.get_real(key, partition, &cache_key).await;
            let found = self.cache.read_now(&cache_key, real).await?;
            return found.map(|found| remembered(key, found)).transpose();
        }
        let mut from = key;
        loop {
            let mut get = self.client.get(from).comparison(match nearest {
                // Where it goes on behind ours, it was asked for one of them
                Nearest::AtOrBefore if from != key => ComparisonType::Lower,
                Nearest::AtOrAfter if from != key => ComparisonType::Higher,
                Nearest::Equal => ComparisonType::Equal,
                Nearest::AtOrBefore => ComparisonType::Floor,
                Nearest::AtOrAfter => ComparisonType::Ceiling,
                Nearest::Before => ComparisonType::Lower,
                Nearest::After => ComparisonType::Higher,
            });
            if let Some(partition) = &place.partition {
                get = get.partition_key(partition);
            }
            if let Some(index) = &place.index {
                get = get.use_index(index);
            }
            let found = match get.await {
                Ok(found) => record(found),
                Err(OxiaError::KeyNotFound) => return Ok(None),
                Err(error) => return Err(store(error)),
            };
            if !found.key.starts_with(HIDDEN) || key.starts_with(HIDDEN) || place.index.is_some() {
                // Whoever has seen it must not get an older one from the cache
                self.cache.note_changed(&found.key, Some(found.version.id));
                return Ok(Some(found));
            }
            // On to the next one that isn't ours
            from = if matches!(nearest, Nearest::AtOrBefore | Nearest::Before) { HIDDEN } else { HIDDEN_END };
        }
    }

    async fn get_cached(&self, key: &str, partition: Option<&str>) -> Result<Option<KeyRecord>, Error> {
        let Some(cache_key) = cache_key(key, partition) else {
            let place = KeyPlace { partition: partition.map(str::to_owned), index: None };
            return self.get(key, Nearest::Equal, &place).await;
        };
        let real = async || self.get_real(key, partition, &cache_key).await;
        let found = self.cache.read(&cache_key, real).await?;
        found.map(|found| remembered(key, found)).transpose()
    }

    async fn delete(&self, key: &str, expected: Expected, partition: Option<&str>) -> Result<Deleted, Error> {
        self.check_open()?;
        let cache_key = cache_key(key, partition);
        // It forgets the key when it is dropped, whatever has become of it
        let _write = cache_key.as_deref().map(|cache_key| self.cache.begin(cache_key, false));
        let mut delete = self.client.delete(key);
        if let Expected::Version(id) = expected {
            delete = delete.expected_version_id(id);
        }
        if let Some(partition) = partition {
            delete = delete.partition_key(partition);
        }
        match delete.await {
            Ok(()) => Ok(Deleted::Done),
            Err(OxiaError::KeyNotFound) => Ok(Deleted::Nothing),
            Err(OxiaError::UnexpectedVersionId) => Ok(Deleted::Unexpected),
            Err(error) => Err(store(error)),
        }
    }

    async fn delete_range(&self, start: &str, end: &str, partition: Option<&str>) -> Result<(), Error> {
        self.check_open()?;
        // Also if it fails or is dropped, as some may be gone. It is told of all of them only later
        let _forget = Forget(&self.cache);
        for (start, end) in around_hidden(self.order, start, end) {
            let mut delete = self.client.delete_range(start, end);
            if let Some(partition) = partition {
                delete = delete.partition_key(partition);
            }
            delete.await.map_err(store)?;
        }
        Ok(())
    }

    async fn list(
        &self,
        start: &str,
        end: &str,
        place: &KeyPlace,
    ) -> Result<LocalBoxStream<'static, Result<String, Error>>, Error> {
        if place.index.is_some() && place.partition.is_none() {
            // The client puts what the shards list in the order of the keys, not of those in the
            // index, which it isn't told
            let found = self.scan(start, end, place).await?;
            return Ok(found.map_ok(|found| found.key).boxed_local());
        }
        let end =
            if place.index.is_some() && end.is_empty() { index_end(self.order) } else { end.to_owned() };
        let mut list = self.client.list(start, end);
        if let Some(partition) = &place.partition {
            list = list.partition_key(partition);
        }
        if let Some(index) = &place.index {
            list = list.use_index(index);
        }
        let with_ours = start.starts_with(HIDDEN);
        let is_wanted = move |key: &String| with_ours || !key.starts_with(HIDDEN);
        let keys = list.stream().await.map_err(store)?;
        Ok(keys.map_err(store).try_filter(move |key| std::future::ready(is_wanted(key))).boxed_local())
    }

    async fn scan(
        &self,
        start: &str,
        end: &str,
        place: &KeyPlace,
    ) -> Result<LocalBoxStream<'static, Result<KeyRecord, Error>>, Error> {
        self.check_open()?;
        let end =
            if place.index.is_some() && end.is_empty() { index_end(self.order) } else { end.to_owned() };
        let mut scan = self.client.range_scan(start, end);
        if let Some(partition) = &place.partition {
            scan = scan.partition_key(partition);
        }
        if let Some(index) = &place.index {
            scan = scan.use_index(index);
        }
        let with_ours = start.starts_with(HIDDEN);
        let is_wanted = move |found: &KeyRecord| with_ours || !found.key.starts_with(HIDDEN);
        let cache = self.cache.clone();
        let found =
            scan.stream().await.map_err(store)?.map_ok(record).map_err(store).inspect_ok(move |found| {
                // Whoever has seen it must not get an older one from the cache
                cache.note_changed(&found.key, Some(found.version.id));
            });
        Ok(found.try_filter(move |found| std::future::ready(is_wanted(found))).boxed_local())
    }

    async fn changes(&self) -> Result<LocalBoxStream<'static, KeyChange>, Error> {
        let changes = self.client.notifications().await.map_err(store)?;
        let changes = changes.map(|change| match change {
            Notification::KeyCreated { key, version_id: Some(version) }
            | Notification::KeyModified { key, version_id: Some(version) } => KeyChange::Put { key, version },
            Notification::KeyDeleted { key } => KeyChange::Delete { key },
            Notification::KeyRangeDeleted { key, key_range_last } => {
                KeyChange::DeleteRange { start: key, end: key_range_last.filter(|end| !end.is_empty()) }
            }
            // Also what a newer version may tell
            _ => KeyChange::Missed,
        });
        Ok(changes.boxed_local())
    }

    async fn sequence(&self, key: &str, partition: &str) -> Result<LocalBoxStream<'static, String>, Error> {
        Ok(self.client.sequence_updates(key, partition).await.map_err(store)?.boxed_local())
    }

    async fn close(&self) -> Result<(), Error> {
        self.is_closed.set(true);
        self.listener.take();
        self.client.close().await.map_err(store)
    }
}

fn version(version: Version) -> KeyVersion {
    KeyVersion {
        id: version.version_id,
        modifications: version.modifications_count,
        created_ms: version.created_timestamp,
        modified_ms: version.modified_timestamp,
        session: version.session_id,
        identity: version.client_identity,
    }
}

fn record(found: GetResult) -> KeyRecord {
    KeyRecord {
        key: found.key,
        value: found.value.unwrap_or_default(),
        version: version(found.version),
        index_key: found.secondary_index_key,
    }
}
