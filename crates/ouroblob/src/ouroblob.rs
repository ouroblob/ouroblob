use std::cell::Cell;
use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

use compio::runtime::JoinHandle;
use ouroblob_meta::HIDDEN;
use ouroblob_meta::Keys;
#[cfg(any(test, compio_sim))]
use ouroblob_meta::MemoryKeys;
#[cfg(any(test, compio_sim))]
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::Meta as _;
#[cfg(not(any(test, compio_sim)))]
use ouroblob_meta::OxiaKeys;
#[cfg(not(any(test, compio_sim)))]
use ouroblob_meta::OxiaMeta;
use ouroblob_types::Uuid;

use crate::Delete;
use crate::DeleteRange;
use crate::Error;
use crate::Find;
use crate::Get;
use crate::Head;
use crate::IntoValue;
use crate::List;
use crate::Put;
use crate::Result;
use crate::Scan;
use crate::Update;
use crate::Walk;
use crate::Watch;
use crate::journal::Journals;
use crate::objects::Client;

/// The state of the cluster and the records of its data.
#[cfg(not(any(test, compio_sim)))]
pub(crate) type Meta = OxiaMeta;
#[cfg(any(test, compio_sim))]
pub(crate) type Meta = MemoryMeta;
pub(crate) type Catalog = ouroblob_catalog::RecordCatalog<Meta>;

/// The most chunks that the record of a key lists.
const MAX_LISTED: usize = 16;

/// The keys of users.
#[cfg(not(any(test, compio_sim)))]
pub(crate) type UserKeys = OxiaKeys;
#[cfg(any(test, compio_sim))]
pub(crate) type UserKeys = MemoryKeys;

/// Stores values of any size under keys, and finds them again.
///
/// Clones are the same client. It stays on the thread that made it.
#[derive(Clone)]
pub struct Ouroblob(pub(crate) Rc<Inner>);

pub(crate) struct Inner {
    /// Writes and reads the data.
    pub(crate) client: Client<Catalog, Meta>,
    pub(crate) meta: Meta,
    pub(crate) keys: UserKeys,
    /// The id of the namespace of the keys.
    pub(crate) namespace: Uuid,
    pub(crate) journals: Journals,
    /// With more chunks, a piece has a record of its own from the start, so that of the key stays
    /// small.
    pub(crate) max_listed: Cell<usize>,
    /// The task that shows that this client uses the namespace. It ends when this is dropped.
    presence: RefCell<Option<JoinHandle<()>>>,
}

impl fmt::Debug for Ouroblob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Ouroblob({})", self.0.namespace)
    }
}

impl Ouroblob {
    /// Makes a client of its parts. The namespace of the keys has this id.
    #[doc(hidden)]
    pub fn new(client: Client<Catalog, Meta>, meta: Meta, keys: UserKeys, namespace: Uuid) -> Self {
        let (journals, presence) = (Journals::default(), RefCell::default());
        let max_listed = Cell::new(MAX_LISTED);
        Self(Rc::new(Inner { client, meta, keys, namespace, journals, max_listed, presence }))
    }

    /// Lets the record of a key list only so many chunks, so that tests need no large values for
    /// what happens to those that have more.
    #[cfg(compio_sim)]
    #[doc(hidden)]
    pub fn set_max_listed(&self, chunks: usize) {
        self.0.max_listed.set(chunks);
    }

    /// Keeps the task that shows that this client uses the namespace.
    #[cfg(not(any(test, compio_sim)))]
    pub(crate) fn with_presence(self, presence: JoinHandle<()>) -> Self {
        self.0.presence.replace(Some(presence));
        self
    }

    /// Stores a value under a key, and replaces the one that is there. Nobody sees it before all
    /// of it is stored, and if it fails, the old value stays. If this is dropped before its end,
    /// nobody knows, as after [`Error::Unknown`]: the key may just be about to be written.
    ///
    /// ```no_run
    /// # async fn example(ouroblob: ouroblob::Ouroblob) -> ouroblob::Result<()> {
    /// let first = ouroblob.put("cat", "meow").attribute("kind", "sound").await?;
    /// ouroblob.put("cat", "purr").if_version(first.version.id).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`Error::Conflict`] when the condition isn't met.
    /// - [`Error::Input`] when the stream with the value fails.
    /// - [`Error::Invalid`] for a key or an index that can't be one, or if the attributes and
    ///   indexes take more than 1 MiB.
    /// - [`Error::Unavailable`] when too few nodes or Oxia can't be reached. Nothing has changed.
    /// - [`Error::Unknown`] when the answer to the last step was lost. That can take 90 seconds.
    pub fn put<How>(&self, key: impl Into<String>, value: impl IntoValue<How>) -> Put {
        Put::new(self.clone(), key.into(), value.into_value())
    }

    /// Finds a value, or nothing if there is no such key. Its data comes once it is read. What
    /// others have written is seen some milliseconds later: see [`Find::fresh`].
    ///
    /// ```no_run
    /// # async fn example(ouroblob: ouroblob::Ouroblob) -> ouroblob::Result<()> {
    /// if let Some(found) = ouroblob.get("cat").range(..4).await? {
    ///     println!("{} bytes, starts with {:?}", found.record.size, found.value.bytes().await?);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Whoever reads it slowly still gets this version, also if the key is written or deleted
    /// meanwhile. After an hour or more, the data can be [gone](Error::Gone).
    pub fn get(&self, key: impl Into<String>) -> Get {
        Find::new(self.clone(), key.into())
    }

    /// Finds what is known about a value, without its data.
    pub fn head(&self, key: impl Into<String>) -> Head {
        Find::new(self.clone(), key.into())
    }

    /// Changes what is said about a value, without writing its data again. That makes a new version,
    /// also if nothing is different.
    ///
    /// **An ephemeral key then belongs to this client:** it goes away with this one, and no longer
    /// with the client that has put it.
    ///
    /// # Errors
    ///
    /// Like those of [`put`](Self::put), and [`Error::NotFound`] when there is no such key.
    pub fn update(&self, key: impl Into<String>) -> Update {
        Update::new(self.clone(), key.into())
    }

    /// Deletes a key. Its data takes space for about two more days.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] when there is no such key, [`Error::Conflict`] when it has another
    /// version, and [`Error::Unknown`] when the answer was lost.
    pub fn delete(&self, key: impl Into<String>) -> Delete {
        Delete::new(self.clone(), key.into())
    }

    /// Deletes all keys from `start` to before `end`, in the order of the namespace. An empty `end`
    /// is none. Others can see some of them gone and others not yet.
    ///
    /// Look at the order first: unless the namespace has `keySorting: natural`, all keys with fewer
    /// `/` come before those with more, whatever they begin with. So from `x:a` to `x:a/` are also
    /// `x:b` and `y:a`, which may belong to somebody else. A range from `x:a/` to
    /// `x:a/~`, with as many `/` in both, only has keys that begin with `x:a/`.
    ///
    /// # Errors
    ///
    /// [`Error::Unknown`] when some or all of it may not be done.
    pub fn delete_range(&self, start: impl Into<String>, end: impl Into<String>) -> DeleteRange {
        DeleteRange::new(self.clone(), start.into(), end.into())
    }

    /// Tells what happens to a key from now on, or to [all that start like it](Watch::prefix).
    ///
    /// ```no_run
    /// # use futures_util::StreamExt;
    /// # async fn example(ouroblob: ouroblob::Ouroblob) -> ouroblob::Result<()> {
    /// let mut events = ouroblob.watch("cats/").prefix().with_current().await?;
    /// while let Some(event) = events.next().await {
    ///     println!("{event:?}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The changes of one key come in order. After a lost connection it goes on where it was, unless
    /// that takes about an hour: see [`Event::Missed`](crate::Event::Missed).
    /// In rare cases, a shard of Oxia goes silent without that: see [the guide].
    ///
    /// [the guide]: https://github.com/ouroblob/ouroblob/blob/main/skills/key-value/SKILL.md#watch
    pub fn watch(&self, key: impl Into<String>) -> Watch {
        Watch::new(self.clone(), key.into())
    }

    /// Returns the keys from `start` to before `end`, in the order of the namespace, as a stream.
    /// An empty `end` is none.
    ///
    /// In a namespace of Oxia that isn't told otherwise, keys come first by how many `/` they have.
    /// With `keySorting: natural`, they are in the order of their bytes.
    pub fn list(&self, start: impl Into<String>, end: impl Into<String>) -> List {
        Walk::new(self.clone(), start.into(), end.into())
    }

    /// Like [`list`](Self::list), but returns the values. The data of each only comes once it is
    /// read.
    pub fn scan(&self, start: impl Into<String>, end: impl Into<String>) -> Scan {
        Walk::new(self.clone(), start.into(), end.into())
    }

    /// Ends the session of this client, and with it all ephemeral keys that it has written. After
    /// that, neither this nor a clone of it can do anything. Oxia also ends the session some seconds
    /// after a client was dropped without this.
    ///
    /// # Errors
    ///
    /// [`Error::Unknown`] when Oxia can't be reached. Then the session ends by itself after its
    /// timeout, and the client is closed all the same.
    pub async fn close(&self) -> Result<()> {
        self.0.presence.take();
        let keys = self.0.keys.close().await;
        self.0.meta.close().await.and(keys).map_err(|error| Error::Unknown(error.to_string()))
    }
}

/// Refuses a key that no user can have.
pub(crate) fn check_key(key: &str) -> Result<()> {
    if key.is_empty() || key.starts_with(HIDDEN) {
        return Err(Error::Invalid(format!("{key:?} can't be a key: it is empty or starts with {HIDDEN}")));
    }
    Ok(())
}

/// Refuses the name of an index that no user can have.
pub(crate) fn check_index(name: &str) -> Result<()> {
    let ours = HIDDEN.trim_end_matches('/');
    if name.is_empty() || name.contains('/') || name.starts_with(ours) {
        let reason = format!("{name:?} can't be an index: it is empty, has a /, or starts with {ours}");
        return Err(Error::Invalid(reason));
    }
    Ok(())
}
