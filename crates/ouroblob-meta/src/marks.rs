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

use compio::time::sleep;
use futures_util::TryStreamExt;
use futures_util::future::join_all;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;
use prost::Message;
use xxhash_rust::xxh3::xxh3_64;

use crate::CLUSTER_FORMAT;
use crate::EVEN_GUARDS;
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

/// How many marks a namespace has, and how many guards that of the cluster. It is a power of two, like
/// the number of shards in most cases, as each part of the hashes is whole then. A shard that has at
/// least 1/2048 of the hashes has one for sure.
const MARKS: usize = 4096;
/// The first format that has namespaces of users.
const NAMESPACES_FORMAT: u32 = 3;
/// How long after it has read that a namespace is new somebody may make marks. Later, others may
/// have made all of them, and have lost some. It only bounds when they are sent: one that is on its
/// way while a shard is lost for the first time can still hide that.
const MAKE_WITHIN: Duration = Duration::from_secs(60);
/// What the records of the namespaces start with, and no others.
const NAMESPACES: &str = "namespace:";
const NAMESPACES_END: &str = "namespace;";
/// What the records of those start with that were given up, with their ids.
const GIVEN_UP: &str = "namespace-gone:";
/// What the hidden keys start with that say which clients use a namespace. Each goes away with its
/// client.
const CLIENTS: &str = "__ouroblob/client-";
const CLIENTS_END: &str = "__ouroblob/client.";

/// How often a client looks whether its namespace was given up, and whether its hidden key is there.
const LOOK: Duration = Duration::from_secs(10);

/// What the cluster knows of a namespace.
#[derive(Clone, PartialEq, Message)]
struct StoredNamespace {
    #[prost(string, tag = "1")]
    id: String,
    /// Whether all marks were there. Nobody uses it before that.
    #[prost(bool, tag = "2")]
    is_marked: bool,
    /// Whether somebody is about to give it up. Nobody begins to use it then, but whoever uses it
    /// goes on.
    #[prost(bool, tag = "3")]
    is_closing: bool,
    /// Whether its keys are being deleted. Then nobody uses it ever again, whatever is left of it.
    #[prost(bool, tag = "4")]
    is_deleting: bool,
    /// When it was given up, by the clock of the store, or 0. Nobody uses it any more then, but all of
    /// it is still there for a while.
    #[prost(uint64, tag = "5")]
    closed_ms: u64,
}

/// Later versions can add a number that only goes up, which shows that Oxia has an older state.
#[derive(Clone, PartialEq, Message)]
struct StoredMark {
    /// The id of the namespace.
    #[prost(string, tag = "1")]
    id: String,
}

/// How to give up a namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GiveUp {
    /// Whether its keys may be deleted.
    pub may_delete_keys: bool,
    /// After what time to look for the second time whether something speaks against it. Clients that
    /// had lost the store show up again until then.
    pub look_again_after: Duration,
    /// For how long all of it stays, so that somebody can take it back.
    pub pause: Duration,
}

impl GiveUp {
    /// Begins with the times that are safe.
    #[must_use]
    pub fn new(may_delete_keys: bool) -> Self {
        Self { may_delete_keys, look_again_after: LOOK * 5, pause: Duration::from_secs(24 * 60 * 60) }
    }
}

/// How far a namespace is given up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GivenUp {
    /// Nobody can use it, but all of it is still there. It has to be given up once more after this
    /// time.
    Closed(Duration),
    /// The one with this id is gone for good.
    Gone(Uuid),
}

/// A namespace that somebody has begun to give up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClosedNamespace {
    /// Its name.
    pub name: String,
    /// When it was closed, by the clock of the store. Nothing if that has stopped before.
    pub closed_ms: Option<u64>,
    /// Whether its keys are being deleted, so that nobody can take it back.
    pub is_deleting: bool,
}

/// A namespace of users that is ready to be used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NamespaceEntry {
    pub(crate) id: Uuid,
    pub(crate) name: String,
}

/// Returns names that begin like this, each with a hash in another one of [`MARKS`] equal parts of
/// all hashes.
fn spread(start: &str) -> Vec<String> {
    let mut found = vec![String::new(); MARKS];
    let mut left = MARKS;
    for number in 0_u64.. {
        let name = format!("{start}{number}");
        // As Oxia does it: the low 32 bits count
        let hash = xxh3_64(name.as_bytes()) & u64::from(u32::MAX);
        let part = &mut found[((hash * MARKS as u64) >> 32) as usize];
        if part.is_empty() {
            *part = name;
            left -= 1;
        }
        if left == 0 {
            break;
        }
    }
    found
}

/// Returns a partition for each mark, whose hash is in its part of all hashes.
fn partitions() -> &'static [String] {
    static PARTITIONS: OnceLock<Vec<String>> = OnceLock::new();
    PARTITIONS.get_or_init(|| spread("mark-"))
}

/// Returns the keys of the guards of the cluster since 0.3.0. They have no partition, so their own
/// hash counts, and that of each is in another part of all hashes.
pub fn guard_keys() -> &'static [String] {
    static KEYS: OnceLock<Vec<String>> = OnceLock::new();
    KEYS.get_or_init(|| spread(EVEN_GUARDS))
}

fn namespace_key(name: &str) -> String {
    // Keys of ours have no `/`
    format!("{NAMESPACES}{}", name.replace('%', "%25").replace('/', "%2F"))
}

fn namespace_name(key: &str) -> String {
    key[NAMESPACES.len()..].replace("%2F", "/").replace("%25", "%")
}

fn decode_namespace(key: &str, value: &[u8]) -> Result<(Uuid, StoredNamespace), Error> {
    let stored: StoredNamespace = read_record(key, value)?;
    Ok((stored.id.parse().map_err(|error| invalid(key, format!("{error}")))?, stored))
}

/// Returns the numbers of the marks that are there, each with the id that it has.
async fn marks_find(keys: &impl Keys) -> Result<BTreeMap<usize, Uuid>, Error> {
    let start = format!("{HIDDEN}mark-");
    let marks = keys.scan(&start, &format!("{HIDDEN}mark."), &KeyPlace::default()).await?;
    let marks = marks.and_then(async |mark| {
        let number = mark.key[start.len()..]
            .parse::<usize>()
            .map_err(|error| invalid(&mark.key, format!("{error}")))?;
        let StoredMark { id } = read_record(&mark.key, &mark.value)?;
        Ok((number, id.parse::<Uuid>().map_err(|error| invalid(&mark.key, format!("{error}")))?))
    });
    marks.try_collect().await
}

/// Returns how many marks are missing, or have another id.
pub(crate) async fn marks_lost(keys: &impl Keys, id: Uuid) -> Result<usize, Error> {
    let found = marks_find(keys).await?;
    Ok((0..MARKS).filter(|number| found.get(number) != Some(&id)).count())
}

/// Returns all namespaces that are ready to be used.
pub(crate) async fn namespaces(store: &impl Records) -> Result<Vec<NamespaceEntry>, Error> {
    let mut entries = Vec::new();
    for stored in store.record_scan(NAMESPACES, NAMESPACES_END, usize::MAX).await? {
        let (id, found) = decode_namespace(&stored.key, &stored.value)?;
        if found.is_marked {
            entries.push(NamespaceEntry { id, name: namespace_name(&stored.key) });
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
    let mut is_announced = false;
    loop {
        let read = Stopwatch::start();
        let Some(stored) = ours.record_get(&key).await? else {
            // Users would see our records, and could delete them
            let place = KeyPlace::default();
            if theirs.get(&CLUSTER_FORMAT.key(), crate::Nearest::Equal, &place).await?.is_some() {
                return Err(taken(
                    "a cluster of ouroblob keeps its own state in it. Take another one, which the config of Oxia's \
                     coordinator has to name: see skills/getting-started",
                ));
            }
            namespace_write(ours, &key, StoredNamespace::new(Uuid::new_v4(), false), None).await?;
            continue;
        };
        let (id, StoredNamespace { is_marked, is_closing, .. }) = decode_namespace(&key, &stored.value)?;
        if is_closing {
            return Err(taken("it was given up, or somebody is about to: see skills/key-value"));
        }
        if is_marked && !is_announced {
            // Then it looks again: whoever wants to give it up has seen this client, or has said so
            let client = format!("{CLIENTS}{}", Uuid::new_v4());
            theirs.put(KeyPut { key: client, is_ephemeral: true, ..KeyPut::default() }).await?;
            is_announced = true;
            continue;
        }
        if is_marked {
            return match marks_lost(theirs, id).await? {
                0 => Ok(id),
                lost => Err(Error::NamespaceLost { name: name.to_owned(), lost, of: MARKS }),
            };
        }
        let found = marks_find(theirs).await?;
        if found.values().any(|found| *found != id) {
            return Err(taken(
                "another cluster uses it, or this one has lost what it knew of it: see skills/backup",
            ));
        }
        if (0..MARKS).all(|number| found.contains_key(&number)) {
            namespace_write(ours, &key, StoredNamespace::new(id, true), Some(stored.version)).await?;
        } else if read.elapsed() < MAKE_WITHIN {
            marks_write(theirs, id, &found, Expected::Absent).await?;
        }
    }
}

/// Makes a namespace known again of which the cluster has lost its own record, under the id that its
/// marks have, and returns that. All data of its values names it. Only a person knows whether it was
/// this cluster that used it.
///
/// # Errors
///
/// - [`Error::NamespaceTaken`] if not all marks are there with the same id, or if this cluster knows
///   the namespace or the id already.
/// - When a store fails.
pub async fn namespace_adopt(
    ours: &(impl Meta + Records),
    theirs: &impl Keys,
    name: &str,
) -> Result<Uuid, Error> {
    let taken = |reason| Error::NamespaceTaken { name: name.to_owned(), reason };
    let marks = marks_find(theirs).await?;
    let id = *marks.values().next().ok_or_else(|| taken("nobody has ever used it for keys"))?;
    if !(0..MARKS).all(|number| marks.contains_key(&number)) || marks.values().any(|found| *found != id) {
        return Err(taken("it has lost some keys as well, so nobody can tell whose it is"));
    }
    if namespaces(ours).await?.iter().any(|known| known.id == id || known.name == name) {
        return Err(taken("this cluster knows it already"));
    }
    if namespace_given_up(ours, id).await? {
        return Err(taken("it was given up, and its data is deleted"));
    }
    // Somebody may have tried to open it since, which has left a new id that nothing uses
    let key = namespace_key(name);
    let old = ours.record_get(&key).await?.map(|stored| stored.version);
    namespace_write(ours, &key, StoredNamespace::new(id, true), old).await?;
    // Somebody may have done the same at this moment
    let is_there = namespaces(ours).await?.iter().any(|known| known.id == id && known.name == name);
    if is_there { Ok(id) } else { Err(taken("somebody else has just changed what is known of it")) }
}

impl StoredNamespace {
    fn new(id: Uuid, is_marked: bool) -> Self {
        Self { id: id.to_string(), is_marked, ..Self::default() }
    }
}

/// Writes a namespace into the state of the cluster. Returns nothing if somebody has changed it.
async fn namespace_write(
    ours: &impl Records,
    key: &str,
    namespace: StoredNamespace,
    expected: Option<RecordVersion>,
) -> Result<Option<RecordVersion>, Error> {
    ours.record_put(key, with_format(namespace.encode_to_vec(), NAMESPACES_FORMAT), expected).await
}

/// Whether the namespace with this id was given up for good. So no key in it needs any data, and it
/// isn't lost. That is known as long as the state of the cluster is.
///
/// # Errors
///
/// When the store fails.
pub async fn namespace_given_up(ours: &impl Records, id: Uuid) -> Result<bool, Error> {
    Ok(ours.record_get(&given_up_key(id)).await?.is_some())
}

pub(crate) fn given_up_key(id: Uuid) -> String {
    format!("{GIVEN_UP}{id}")
}

/// Returns the namespaces that somebody has begun to give up, and that aren't gone yet.
///
/// # Errors
///
/// When the store fails.
pub async fn namespaces_closed(ours: &impl Records) -> Result<Vec<ClosedNamespace>, Error> {
    let mut closed = Vec::new();
    for stored in ours.record_scan(NAMESPACES, NAMESPACES_END, usize::MAX).await? {
        let (_, StoredNamespace { is_closing, is_deleting, closed_ms, .. }) =
            decode_namespace(&stored.key, &stored.value)?;
        if is_closing {
            let name = namespace_name(&stored.key);
            closed.push(ClosedNamespace {
                name,
                closed_ms: (closed_ms > 0).then_some(closed_ms),
                is_deleting,
            });
        }
    }
    Ok(closed)
}

/// Shows that a client uses a namespace, for as long as the client is open: its hidden key goes away
/// with each session that ends. If the namespace was given up, this closes the client, as the data of
/// all that it writes would be deleted. Returns whether that was why it has ended.
pub async fn namespace_stay(ours: &impl Records, theirs: &impl Keys, name: &str, id: Uuid) -> bool {
    let (key, client) = (namespace_key(name), format!("{CLIENTS}{}", Uuid::new_v4()));
    let is_given_up = async || {
        let is_given_up = match ours.record_get(&key).await? {
            Some(stored) => match decode_namespace(&key, &stored.value)? {
                (known, found) if known == id => found.closed_ms > 0 || found.is_deleting,
                _ => namespace_given_up(ours, id).await?,
            },
            // It may also be lost, and then somebody can make it known again
            None => namespace_given_up(ours, id).await?,
        };
        let place = KeyPlace::default();
        if !is_given_up && theirs.get(&client, crate::Nearest::Equal, &place).await?.is_none() {
            theirs.put(KeyPut { key: client.clone(), is_ephemeral: true, ..KeyPut::default() }).await?;
        }
        Ok::<_, Error>(is_given_up)
    };
    let mut is_seen = true;
    loop {
        match is_given_up().await {
            Ok(true) => {
                _ = theirs.close().await;
                return true;
            }
            Err(Error::Closed) => return false,
            Ok(false) => {
                if !is_seen {
                    tracing::info!(namespace = name, "Oxia shows again that this client uses the namespace");
                }
                is_seen = true;
            }
            // It looks again, and says so once
            Err(error) => {
                if is_seen {
                    tracing::warn!(
                        namespace = name, %error,
                        "can't tell whether Oxia still shows that this client uses the namespace: it must \
                         not be given up now"
                    );
                }
                is_seen = false;
            }
        }
        sleep(LOOK).await;
    }
}

/// Has the cluster forget a namespace for good, in two steps. The first one closes it: nobody can use
/// it any more, but [`namespace_take_back`] can open it again. After [`GiveUp::pause`], the same call
/// deletes its keys, and from then on, nothing in it needs any data. Its name can be used again then,
/// for a new one.
///
/// `theirs` are its keys, or nothing if Oxia says that it doesn't have it: it may still have keys
/// then, so that needs [`GiveUp::may_delete_keys`], too.
///
/// If this stops halfway, nobody can begin to use the namespace, and doing it again goes on. Once it
/// has begun to delete, nothing speaks against it any more.
///
/// # Errors
///
/// - [`Error::NamespaceTaken`] if the cluster doesn't know the namespace, if a client uses it, if it
///   may still have keys and they may not be deleted, or if its marks have another id than the
///   cluster knows. Nothing has changed then.
/// - [`Error::NamespaceTaken`] also if somebody else does the same at this moment.
/// - When a store fails.
pub async fn namespace_give_up(
    ours: &impl Records,
    theirs: Option<&impl Keys>,
    name: &str,
    how: GiveUp,
) -> Result<GivenUp, Error> {
    let refuse = |reason| Error::NamespaceTaken { name: name.to_owned(), reason };
    let changed = "somebody else has just changed what is known of it";
    let key = namespace_key(name);
    // First, so that no client begins to use it without being seen here
    let (id, found, version) = loop {
        let stored = ours.record_get(&key).await?.ok_or_else(|| refuse("this cluster doesn't know it"))?;
        let (id, found) = decode_namespace(&key, &stored.value)?;
        let closing = StoredNamespace { is_closing: true, ..found.clone() };
        if let Some(version) = namespace_write(ours, &key, closing, Some(stored.version)).await? {
            break (id, found, version);
        }
    };
    // It isn't whole any more once something is deleted, so all that can be done then is to go on
    let looks = if found.is_deleting { 0 } else { 2 };
    for look in 0..looks {
        if look > 0 {
            sleep(how.look_again_after).await;
        }
        if let Some(reason) = reason_to_keep(theirs, id, found.is_marked, how.may_delete_keys).await? {
            if !found.is_closing {
                namespace_write(ours, &key, found, Some(version)).await?;
            }
            return Err(refuse(reason));
        }
    }

    // By the clock of the store, which has just written it
    let (_, now_ms) = ours.record_get_dated(&key).await?.ok_or_else(|| refuse(changed))?;
    let closed_ms = if found.closed_ms > 0 { found.closed_ms } else { now_ms };
    let left = how.pause.saturating_sub(Duration::from_millis(now_ms.saturating_sub(closed_ms)));
    // Once this says that it is being deleted, nobody opens it again. Whoever has refused or taken it
    // back in between has changed the version
    let is_deleting = found.is_deleting || left.is_zero();
    let closed = StoredNamespace { is_closing: true, is_deleting, closed_ms, ..found };
    let version = namespace_write(ours, &key, closed, Some(version)).await?.ok_or_else(|| refuse(changed))?;
    if !is_deleting {
        return Ok(GivenUp::Closed(left));
    }
    // If somebody has made it anew, then what is in it isn't ours. The marks go last, as nobody could
    // tell that any more without them
    if let Some(theirs) = theirs
        && marks_find(theirs).await?.values().any(|mark| *mark == id)
    {
        theirs.delete_range("", "", None).await?;
        let marks = partitions().iter().enumerate().map(async |(number, partition)| {
            let mark = format!("{HIDDEN}mark-{number:04}");
            theirs.delete(&mark, Expected::Any, Some(partition)).await
        });
        join_all(marks).await.into_iter().try_for_each(|deleted| deleted.map(drop))?;
    }
    // Only now, as its data may be deleted from then on
    let given_up = with_format(StoredNamespace::new(id, false).encode_to_vec(), NAMESPACES_FORMAT);
    ours.record_put(&given_up_key(id), given_up, None).await?;
    if !namespace_given_up(ours, id).await? || !ours.record_delete(&key, version).await? {
        return Err(refuse(changed));
    }
    Ok(GivenUp::Gone(id))
}

/// Returns what speaks against giving up a namespace, as far as it can be seen now.
async fn reason_to_keep(
    theirs: Option<&impl Keys>,
    id: Uuid,
    is_marked: bool,
    may_delete_keys: bool,
) -> Result<Option<&'static str>, Error> {
    let Some(theirs) = theirs else {
        let reason = "Oxia says that it doesn't have it, so nobody can tell whether it still has keys";
        return Ok((!may_delete_keys).then_some(reason));
    };
    let has_any = async |start, end| {
        let mut keys = theirs.list(start, end, &KeyPlace::default()).await?;
        Ok::<_, Error>(keys.try_next().await?.is_some())
    };
    let is_whole = |marks: &BTreeMap<_, _>| (0..MARKS).all(|number| marks.get(&number) == Some(&id));
    let marks = marks_find(theirs).await?;
    Ok(if !is_marked && marks.values().any(|mark| *mark != id) {
        Some(
            "the cluster has lost what it knew of it, and has a new id for it that nothing uses. Run `ouroblob \
             accept-loss` with its name first: see skills/backup",
        )
    } else if has_any(CLIENTS, CLIENTS_END).await? {
        Some("a program uses it. Stop all of them first. One that has crashed counts for some seconds more")
    } else if may_delete_keys {
        None
    } else if has_any("", "").await? {
        Some("it still has keys")
    } else if is_marked && !(is_whole(&marks) && is_whole(&marks_find(theirs).await?)) {
        // Before and after the look for keys: a shard that was away in between has shown none
        Some("Oxia has lost some of it, so nobody can tell whether it still has keys: see skills/backup")
    } else {
        None
    })
}

/// Opens a namespace again that was given up, or that somebody has begun to give up. All of it is
/// still there.
///
/// # Errors
///
/// - [`Error::NamespaceTaken`] if nobody has given it up, or if its keys are being deleted.
/// - When the store fails.
pub async fn namespace_take_back(ours: &impl Records, name: &str) -> Result<(), Error> {
    let refuse = |reason| Error::NamespaceTaken { name: name.to_owned(), reason };
    let key = namespace_key(name);
    loop {
        let stored = ours.record_get(&key).await?.ok_or_else(|| refuse("this cluster doesn't know it"))?;
        let (_, found) = decode_namespace(&key, &stored.value)?;
        if found.is_deleting {
            return Err(refuse("its keys are being deleted, so there is no way back"));
        }
        if !found.is_closing {
            return Err(refuse("nobody has given it up"));
        }
        let open = StoredNamespace { is_closing: false, closed_ms: 0, ..found };
        if namespace_write(ours, &key, open, Some(stored.version)).await?.is_some() {
            return Ok(());
        }
    }
}

/// Writes the marks that aren't there, or have another id.
async fn marks_write(
    keys: &impl Keys,
    id: Uuid,
    found: &BTreeMap<usize, Uuid>,
    expected: Expected,
) -> Result<(), Error> {
    let writes = partitions().iter().enumerate().filter(|(number, _)| found.get(number) != Some(&id));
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
    let found = marks_find(keys).await?;
    marks_write(keys, id, &found, Expected::Any).await?;
    Ok((0..MARKS).filter(|number| found.get(number) != Some(&id)).count())
}

#[cfg(test)]
#[path = "tests/marks.rs"]
mod tests;
