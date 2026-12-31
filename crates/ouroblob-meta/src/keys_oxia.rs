use std::rc::Rc;

use ::oxia::ComparisonType;
use ::oxia::GetResult;
use ::oxia::Notification;
use ::oxia::OxiaClient;
use ::oxia::OxiaError;
use ::oxia::Version;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream::LocalBoxStream;
use ouroblob_types::Uuid;

use crate::Error;
use crate::KeyOrder;
use crate::OxiaOptions;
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
use crate::oxia::connect;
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

/// The keys of users, in a namespace of Oxia.
#[derive(Clone, Debug)]
pub struct OxiaKeys {
    client: OxiaClient,
    order: KeyOrder,
    identity: Rc<str>,
}

impl OxiaKeys {
    /// Connects to the namespace that the options name. Whoever sees its keys that go away with a
    /// session finds `identity` there, or a random one.
    ///
    /// # Errors
    ///
    /// When Oxia can't be reached or doesn't have the namespace.
    pub async fn connect(options: OxiaOptions, identity: Option<String>) -> Result<Self, Error> {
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
        Ok(Self { client, order, identity: identity.into() })
    }

    /// Returns what tells this client's sessions from those of others.
    pub fn identity(&self) -> &str {
        &self.identity
    }
}

impl Keys for OxiaKeys {
    fn order(&self) -> KeyOrder {
        self.order
    }

    async fn put(&self, put: KeyPut) -> Result<Option<(String, KeyVersion)>, Error> {
        let KeyPut { key, value, expected, partition, steps, indexes, is_ephemeral } = put;
        let mut put = self.client.put(key, value);
        put = match expected {
            Expected::Any => put,
            Expected::Absent => put.expected_record_not_exists(),
            Expected::Version(id) => put.expected_version_id(id),
        };
        if let Some(partition) = partition {
            put = put.partition_key(partition);
        }
        if !steps.is_empty() {
            put = put.sequence_key_deltas(steps);
        }
        for (name, key) in indexes {
            put = put.secondary_index(name, key);
        }
        if is_ephemeral {
            put = put.ephemeral();
        }
        match put.await {
            Ok(put) => Ok(Some((put.key, version(put.version)))),
            Err(OxiaError::UnexpectedVersionId) => Ok(None),
            Err(error) => Err(store(error)),
        }
    }

    async fn get(&self, key: &str, nearest: Nearest, place: &KeyPlace) -> Result<Option<KeyRecord>, Error> {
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
                return Ok(Some(found));
            }
            // On to the next one that isn't ours
            from = if matches!(nearest, Nearest::AtOrBefore | Nearest::Before) { HIDDEN } else { HIDDEN_END };
        }
    }

    async fn delete(&self, key: &str, expected: Expected, partition: Option<&str>) -> Result<Deleted, Error> {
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
        let found = scan.stream().await.map_err(store)?.map_ok(record).map_err(store);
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
