use bytes::Bytes;
use ouroblob_types::ShelfId;

use crate::Error;
use crate::Meta;
use crate::Namespaces;
use crate::encoding::encode_sequence;
use crate::key::SHELF_SEQUENCE;

/// How many numbers of shelves are left out once the last one is lost. The highest one that is still
/// known is nowhere near that far behind it.
const LEFT_OUT: u64 = 10_000;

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

/// Writes which number a shelf has got last, unless that is there. If it is lost, new shelves get
/// numbers that none has ever had: what refers to an old one must not lead to them. Returns whether
/// it was missing.
///
/// # Errors
///
/// When the store fails, or the record of a shelf can't be read.
pub async fn shelf_sequence_keep(store: &(impl Meta + Records)) -> Result<bool, Error> {
    if store.record_get(SHELF_SEQUENCE).await?.is_some() {
        return Ok(false);
    }
    let shelves = store.shelf_records().await?;
    if let Some(error) = shelves.damaged.into_iter().next() {
        return Err(error);
    }
    let last = shelves.found.iter().map(|(shelf, _)| shelf.id.get()).max();
    // Without any shelf, the first one gets number 2
    let last = ShelfId::new(last.map_or(1, |last| last + LEFT_OUT));
    // If somebody else was faster, that is fine as well
    store.record_put(SHELF_SEQUENCE, encode_sequence(last), None).await?;
    Ok(true)
}

#[cfg(test)]
#[path = "tests/records.rs"]
pub(crate) mod tests;
