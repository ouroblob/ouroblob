//! The store of the keys of users, in a namespace of their own.
//!
//! It can do what Oxia can, and nothing here knows what the values mean. Keys of our own in it
//! start with [`HIDDEN`], and only whoever asks for them by that gets to see them.

use std::cmp::Ordering;

use bytes::Bytes;
use futures_util::stream::LocalBoxStream;

use crate::Error;

/// What our own keys in the namespace of users start with. Each has exactly this one `/`, so that
/// they come one after the other in both orders of Oxia: see [`KeyOrder`].
pub const HIDDEN: &str = "__ouroblob/";
/// Comes after all of them, in both orders.
pub(crate) const HIDDEN_END: &str = "__ouroblob/\u{10ffff}";

/// An index of the ids of pieces, for the keys that got numbers: nobody knows such a key before it
/// is written. Oxia writes it together with the key. Its name can't have a `/`.
pub const PIECES: &str = "__ouroblob-pieces";

/// How the keys of a namespace are sorted. It is chosen when that is made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyOrder {
    /// By their bytes.
    Natural,
    /// First by how many `/` they have, and then by their bytes, with `/` as the last one. This is
    /// what Oxia does unless it is told otherwise.
    Hierarchical,
}

impl KeyOrder {
    /// Compares two keys.
    pub fn compare(self, a: &str, b: &str) -> Ordering {
        match self {
            Self::Natural => a.cmp(b),
            Self::Hierarchical => {
                // Two at the end count as one
                let slashes = |key: &str| {
                    let all = key.bytes().filter(|byte| *byte == b'/').count();
                    all - usize::from(key.ends_with("//"))
                };
                let last = |byte: u8| (byte == b'/', byte);
                let by_bytes = || a.bytes().map(last).cmp(b.bytes().map(last));
                slashes(a).cmp(&slashes(b)).then_with(by_bytes)
            }
        }
    }
}

/// Tells one write of a key from all others, and when it was.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyVersion {
    /// Changes with each write, and is never the same again.
    pub id: i64,
    /// How often the key was written since it was created.
    pub modifications: i64,
    /// When it was created, in milliseconds since 1970.
    pub created_ms: u64,
    /// When it was written last.
    pub modified_ms: u64,
    /// The session that it goes away with, if it does.
    pub session: Option<i64>,
    /// Who has that session.
    pub identity: Option<String>,
}

/// A key and what is stored under it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRecord {
    /// The key.
    pub key: String,
    /// What is stored.
    pub value: Bytes,
    /// Which write it is from.
    pub version: KeyVersion,
    /// The key in the index that it was found by.
    pub index_key: Option<String>,
}

/// Which key is wanted, next to one that is given.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Nearest {
    /// Only that one.
    #[default]
    Equal,
    /// It, or the last one before it.
    AtOrBefore,
    /// It, or the first one after it.
    AtOrAfter,
    /// The last one before it.
    Before,
    /// The first one after it.
    After,
}

/// Where to look for a key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyPlace {
    /// What it was written with. Without it, nothing is found that has one.
    pub partition: Option<String>,
    /// The index that the key is one of.
    pub index: Option<String>,
}

/// What must be there for a write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Expected {
    /// Anything, or nothing.
    #[default]
    Any,
    /// Nothing.
    Absent,
    /// The write with this [id](KeyVersion::id).
    Version(i64),
}

/// A key to be written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyPut {
    /// The key, or the start of it if there are [`steps`](Self::steps).
    pub key: String,
    /// What to store.
    pub value: Bytes,
    /// What must be there. Without a condition if there are steps.
    pub expected: Expected,
    /// Keeps it together with others that have the same.
    pub partition: Option<String>,
    /// If there are some, a number is added to the key for each. It is as much higher than in the
    /// last key of this kind as its step says. That needs a partition.
    pub steps: Vec<u64>,
    /// The names of indexes, each with the key that it has there.
    pub indexes: Vec<(String, String)>,
    /// Whether it goes away once this client is closed, or isn't heard of any more.
    pub is_ephemeral: bool,
}

/// A change of a key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyChange {
    /// It was written.
    Put {
        /// The key.
        key: String,
        /// The [id](KeyVersion::id) of the write.
        version: i64,
    },
    /// It was deleted.
    Delete {
        /// The key.
        key: String,
    },
    /// All keys from `start` to before `end` were deleted, or all from `start` on without one.
    DeleteRange {
        /// The first one.
        start: String,
        /// The end.
        end: Option<String>,
    },
    /// Nobody knows what has changed.
    Missed,
}

/// The keys of users. Each clone is the same client.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Keys: Clone + 'static {
    /// Returns how the keys are sorted.
    fn order(&self) -> KeyOrder;

    /// Writes a key. Returns the key and its version, or nothing if what is there isn't as
    /// expected. That can be our own write, if its answer was lost.
    ///
    /// # Errors
    ///
    /// When the store fails. It may be written all the same.
    async fn put(&self, put: KeyPut) -> Result<Option<(String, KeyVersion)>, Error>;

    /// Reads a key, or the one next to it.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn get(&self, key: &str, nearest: Nearest, place: &KeyPlace) -> Result<Option<KeyRecord>, Error>;

    /// Like [`get`](Self::get) for exactly this key, but it may return what this process remembers.
    /// What others have written is seen a moment later.
    ///
    /// # Errors
    ///
    /// When it isn't remembered and the store fails.
    async fn get_cached(&self, key: &str, partition: Option<&str>) -> Result<Option<KeyRecord>, Error> {
        let place = KeyPlace { partition: partition.map(str::to_owned), index: None };
        self.get(key, Nearest::Equal, &place).await
    }

    /// Deletes a key. Returns whether it was there, or an error if it isn't as expected.
    ///
    /// # Errors
    ///
    /// When the store fails. It may be deleted all the same.
    async fn delete(&self, key: &str, expected: Expected, partition: Option<&str>) -> Result<Deleted, Error>;

    /// Deletes all keys from `start` to before `end`, in the order of the namespace, but none of
    /// ours. An empty end is none.
    ///
    /// # Errors
    ///
    /// When the store fails. Some may be deleted all the same.
    async fn delete_range(&self, start: &str, end: &str, partition: Option<&str>) -> Result<(), Error>;

    /// Returns the keys from `start` to before `end`, in the order of the namespace, without
    /// ours unless `start` is one of them.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn list(
        &self,
        start: &str,
        end: &str,
        place: &KeyPlace,
    ) -> Result<LocalBoxStream<'static, Result<String, Error>>, Error>;

    /// Like [`list`](Self::list), with what is stored.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn scan(
        &self,
        start: &str,
        end: &str,
        place: &KeyPlace,
    ) -> Result<LocalBoxStream<'static, Result<KeyRecord, Error>>, Error>;

    /// Tells what changes from now on, also of our own keys. Those of one key come in order.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn changes(&self) -> Result<LocalBoxStream<'static, KeyChange>, Error>;

    /// Tells the last key that was made of this one by [steps](KeyPut::steps), at first the one that
    /// is there, and then each time that there is a new one. Some may be left out if there are many.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn sequence(&self, key: &str, partition: &str) -> Result<LocalBoxStream<'static, String>, Error>;

    /// Ends the session, and with it all keys that belong to it.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn close(&self) -> Result<(), Error>;
}

/// What a delete has done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deleted {
    /// It is gone now.
    Done,
    /// There was nothing.
    Nothing,
    /// It isn't as expected, and stays.
    Unexpected,
}

/// The parts of a range that have none of our keys.
pub(crate) fn around_hidden(order: KeyOrder, start: &str, end: &str) -> Vec<(String, String)> {
    let is_before = |a: &str, b: &str| order.compare(a, b).is_lt();
    // Without an end, all others come before it
    let ends_before = |at: &str| !end.is_empty() && !is_before(at, end);
    if ends_before(HIDDEN) || !is_before(start, HIDDEN_END) {
        return vec![(start.to_owned(), end.to_owned())];
    }
    let mut parts = Vec::new();
    if is_before(start, HIDDEN) {
        parts.push((start.to_owned(), HIDDEN.to_owned()));
    }
    if !ends_before(HIDDEN_END) {
        parts.push((HIDDEN_END.to_owned(), end.to_owned()));
    }
    parts
}

#[cfg(test)]
#[path = "tests/keys.rs"]
pub(crate) mod tests;
