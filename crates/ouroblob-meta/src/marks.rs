//! How a namespace of users is known to the cluster, and what shows that Oxia has lost some of it.
//!
//! The namespace has hidden marks with its id. There are as many as [`MARKS`], each on another one
//! of as many equal parts of all hashes. A shard has a range of the hashes, also after it was split.
//! So if one comes back empty, its marks are gone. They are made once, before anybody uses the
//! namespace: a mark that is made anew would hide a loss.

#![cfg_attr(compio_sim, allow(dead_code, reason = "the store with real namespaces isn't there"))]

use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::Duration;

use futures_util::TryStreamExt;
use futures_util::future::join_all;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;
use prost::Message;
use xxhash_rust::xxh3::xxh3_64;

use crate::CLUSTER_FORMAT;
use crate::Error;
use crate::Expected;
use crate::HIDDEN;
use crate::KeyPlace;
use crate::KeyPut;
use crate::Keys;
use crate::Meta;
use crate::RecordVersion;
use crate::Records;
use crate::encoding::invalid;
use crate::format::read_record;
use crate::format::with_format;

/// How many marks a namespace has. It is a power of two, like the number of shards in most cases, as
/// each part of the hashes is whole then.
const MARKS: usize = 1024;
/// The first format that has namespaces of users.
const NAMESPACES_FORMAT: u32 = 3;
/// How long after it has read that a namespace is new somebody may make marks. Later, others may
/// have made all of them, and have lost some.
const MAKE_WITHIN: Duration = Duration::from_secs(60);
/// What the records of the namespaces start with, and no others.
const NAMESPACES: &str = "namespace:";
const NAMESPACES_END: &str = "namespace;";

/// What the cluster knows of a namespace.
#[derive(Clone, PartialEq, Message)]
struct StoredNamespace {
    #[prost(string, tag = "1")]
    id: String,
    /// Whether all marks were there. Nobody uses it before that.
    #[prost(bool, tag = "2")]
    is_marked: bool,
}

/// Later versions can add a number that only goes up, which shows that Oxia has an older state.
#[derive(Clone, PartialEq, Message)]
struct StoredMark {
    /// The id of the namespace.
    #[prost(string, tag = "1")]
    id: String,
}

/// A namespace of users that is ready to be used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NamespaceEntry {
    pub(crate) id: Uuid,
    pub(crate) name: String,
}

/// Returns a partition for each mark, whose hash is in its part of all hashes.
fn partitions() -> &'static [String] {
    static PARTITIONS: OnceLock<Vec<String>> = OnceLock::new();
    PARTITIONS.get_or_init(|| {
        let mut found = vec![String::new(); MARKS];
        let mut left = MARKS;
        for number in 0_u64.. {
            let partition = format!("mark-{number}");
            // As Oxia does it: the low 32 bits count
            let hash = xxh3_64(partition.as_bytes()) & u64::from(u32::MAX);
            let part = &mut found[((hash * MARKS as u64) >> 32) as usize];
            if part.is_empty() {
                *part = partition;
                left -= 1;
            }
            if left == 0 {
                break;
            }
        }
        found
    })
}

fn namespace_key(name: &str) -> String {
    // Keys of ours have no `/`
    format!("{NAMESPACES}{}", name.replace('%', "%25").replace('/', "%2F"))
}

fn decode_namespace(key: &str, value: &[u8]) -> Result<(Uuid, bool), Error> {
    let StoredNamespace { id, is_marked } = read_record(key, value)?;
    Ok((id.parse().map_err(|error| invalid(key, format!("{error}")))?, is_marked))
}

/// Returns the numbers of the marks that are there, each with whether it has this id.
async fn marks_find(keys: &impl Keys, id: Uuid) -> Result<BTreeMap<usize, bool>, Error> {
    let start = format!("{HIDDEN}mark-");
    let marks = keys.scan(&start, &format!("{HIDDEN}mark."), &KeyPlace::default()).await?;
    let marks = marks.and_then(async |mark| {
        let number =
            mark.key[start.len()..].parse().map_err(|error| invalid(&mark.key, format!("{error}")))?;
        Ok((number, read_record::<StoredMark>(&mark.key, &mark.value)?.id == id.to_string()))
    });
    marks.try_collect().await
}

/// Returns how many marks are missing, or have another id.
pub(crate) async fn marks_lost(keys: &impl Keys, id: Uuid) -> Result<usize, Error> {
    let found = marks_find(keys, id).await?;
    Ok((0..MARKS).filter(|number| found.get(number) != Some(&true)).count())
}

/// Returns all namespaces that are ready to be used.
pub(crate) async fn namespaces(store: &impl Records) -> Result<Vec<NamespaceEntry>, Error> {
    let mut entries = Vec::new();
    for stored in store.record_scan(NAMESPACES, NAMESPACES_END, usize::MAX).await? {
        let (id, is_marked) = decode_namespace(&stored.key, &stored.value)?;
        if is_marked {
            let name = stored.key[NAMESPACES.len()..].replace("%2F", "/").replace("%25", "%");
            entries.push(NamespaceEntry { id, name });
        }
    }
    Ok(entries)
}

/// Opens the namespace with this name for users, and returns its id, which stays the same for good.
/// `ours` is the state of the cluster, and `theirs` are the keys of the namespace. The first time,
/// this makes it known to the cluster.
///
/// # Errors
///
/// - [`Error::NotUpgraded`] before `finish-upgrade`.
/// - [`Error::NamespaceTaken`] if a cluster keeps its own state there, or another one uses it.
/// - [`Error::NamespaceLost`] if Oxia has lost some of it.
/// - When a store fails.
pub async fn namespace_open(
    ours: &(impl Meta + Records),
    theirs: &impl Keys,
    name: &str,
) -> Result<Uuid, Error> {
    let format = ours.config_get(CLUSTER_FORMAT).await?;
    if format < NAMESPACES_FORMAT {
        return Err(Error::NotUpgraded { found: format, needed: NAMESPACES_FORMAT });
    }
    let taken = |reason| Error::NamespaceTaken { name: name.to_owned(), reason };
    let key = namespace_key(name);
    loop {
        let read = Stopwatch::start();
        let Some(stored) = ours.record_get(&key).await? else {
            // Users would see our records, and could delete them
            let place = KeyPlace::default();
            if theirs.get(&CLUSTER_FORMAT.key(), crate::Nearest::Equal, &place).await?.is_some() {
                return Err(taken("a cluster of ouroblob keeps its own state in it"));
            }
            namespace_write(ours, &key, Uuid::new_v4(), false, None).await?;
            continue;
        };
        let (id, is_marked) = decode_namespace(&key, &stored.value)?;
        if is_marked {
            return match marks_lost(theirs, id).await? {
                0 => Ok(id),
                lost => Err(Error::NamespaceLost { name: name.to_owned(), lost, of: MARKS }),
            };
        }
        let found = marks_find(theirs, id).await?;
        if found.values().any(|is_ours| !is_ours) {
            return Err(taken("another cluster uses it, or this one has lost its id"));
        }
        if found.len() == MARKS {
            namespace_write(ours, &key, id, true, Some(stored.version)).await?;
        } else if read.elapsed() < MAKE_WITHIN {
            marks_write(theirs, id, &found, Expected::Absent).await?;
        }
    }
}

/// Writes a namespace into the state of the cluster, unless somebody has changed it.
async fn namespace_write(
    ours: &impl Records,
    key: &str,
    id: Uuid,
    is_marked: bool,
    expected: Option<RecordVersion>,
) -> Result<(), Error> {
    let value = StoredNamespace { id: id.to_string(), is_marked }.encode_to_vec();
    ours.record_put(key, with_format(value, NAMESPACES_FORMAT), expected).await?;
    Ok(())
}

/// Writes the marks that aren't there, or have another id.
async fn marks_write(
    keys: &impl Keys,
    id: Uuid,
    found: &BTreeMap<usize, bool>,
    expected: Expected,
) -> Result<(), Error> {
    let writes = partitions().iter().enumerate().filter(|(number, _)| found.get(number) != Some(&true));
    let writes = writes.map(|(number, partition)| {
        keys.put(KeyPut {
            key: format!("{HIDDEN}mark-{number:04}"),
            value: StoredMark { id: id.to_string() }.encode_to_vec().into(),
            expected,
            partition: Some(partition.clone()),
            ..KeyPut::default()
        })
    });
    join_all(writes).await.into_iter().try_for_each(|written| written.map(drop))
}

/// Makes the marks of a namespace anew that are lost, and returns how many. What was lost with them
/// counts as deleted from then on. Only a person can decide that.
///
/// # Errors
///
/// When the store fails. It has to be done again then.
pub async fn marks_renew(keys: &impl Keys, id: Uuid) -> Result<usize, Error> {
    let found = marks_find(keys, id).await?;
    marks_write(keys, id, &found, Expected::Any).await?;
    Ok((0..MARKS).filter(|number| found.get(number) != Some(&true)).count())
}

#[cfg(test)]
#[path = "tests/marks.rs"]
mod tests;
