use bytes::Bytes;

use crate::Error;
use crate::Namespaces;

/// A record as it is in the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRecord {
    /// Its key.
    pub key: String,
    /// What it holds.
    pub value: Bytes,
    /// Which write it is from.
    pub version: RecordVersion,
}

/// Tells the writes of a record from each other. None is ever used again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordVersion(pub(crate) i64);

/// Any records in the store of the cluster state, for other crates that keep
/// theirs in it.
///
/// Every write is on the condition that the record is still as it was read. When
/// a reply is lost, the client may send a write again and then find that its own
/// first one has changed the record: a condition that isn't met doesn't mean that
/// nothing was written.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Records: Namespaces {
    /// Reads a record, if it is there.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn record_get(&self, key: &str) -> Result<Option<StoredRecord>, Error>;

    /// Like [`record_get`](Self::record_get), with when it was written last, in milliseconds since
    /// 1970 by the clock of the store.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn record_get_dated(&self, key: &str) -> Result<Option<(StoredRecord, u64)>, Error>;

    /// Returns the value of a record, if it is there, from what this process
    /// remembers. What others have written is seen a moment later.
    ///
    /// # Errors
    ///
    /// When it isn't remembered and the store fails.
    async fn record_get_cached(&self, key: &str) -> Result<Option<Bytes>, Error>;

    /// Returns the value of a record if this process remembers it, without asking the store.
    fn record_known(&self, key: &str) -> Option<Bytes>;

    /// Forgets what this process remembers of a record, for whoever has found out that it is
    /// wrong.
    fn record_forget(&self, key: &str);

    /// Writes a record that has the version `expected`, or isn't there. Returns its
    /// new version, or nothing if that isn't so.
    ///
    /// # Errors
    ///
    /// When the store fails. It may be written all the same.
    async fn record_put(
        &self,
        key: &str,
        value: Vec<u8>,
        expected: Option<RecordVersion>,
    ) -> Result<Option<RecordVersion>, Error>;

    /// Deletes a record that has the version `expected`. Returns whether it had.
    ///
    /// # Errors
    ///
    /// When the store fails. It may be deleted all the same.
    async fn record_delete(&self, key: &str, expected: RecordVersion) -> Result<bool, Error>;

    /// Returns the first `limit` records with keys from `start` to before `end`, in
    /// the order of the bytes. The keys may have no `/`.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn record_scan(&self, start: &str, end: &str, limit: usize) -> Result<Vec<StoredRecord>, Error>;
}

#[cfg(test)]
#[path = "tests/records.rs"]
pub(crate) mod tests;
