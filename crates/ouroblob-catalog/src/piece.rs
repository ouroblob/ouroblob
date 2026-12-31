//! The records of pieces: where the data of a value is now, once it isn't where it was at first.

use std::time::Duration;

use bytes::Bytes;
use futures_util::TryStreamExt;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::PIECES;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Contents;
use crate::Error;
use crate::ObjectRecord;
use crate::Piece;
use crate::PieceRecord;
use crate::Read;
use crate::RecordCatalog;
use crate::ValueRecord;
use crate::WalkPage;
use crate::key;
use crate::value::VALUE_FORMAT;

/// The keys of the records of all pieces start with it, and no others.
const ALL: &str = "piece:";

/// The record of a piece as it was read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FoundPiece {
    /// What it says.
    pub record: PieceRecord,
    /// When it was written last, in milliseconds since 1970, by the clock of the store.
    pub changed_ms: u64,
    /// Which write it is from.
    pub version: RecordVersion,
    /// All that is stored, also what only a newer version knows.
    stored: Bytes,
}

/// What can be done with the records of pieces.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Pieces {
    /// Returns where a piece is, for those who read its data. Nothing if it is still where the
    /// record of its key says.
    ///
    /// # Errors
    ///
    /// When the store fails, or the record is damaged.
    async fn piece_get(&self, piece: Uuid, read: Read) -> Result<Option<PieceRecord>, Error>;

    /// Returns where a piece is if this process remembers it, without asking the store.
    fn piece_known(&self, piece: Uuid) -> Option<PieceRecord>;

    /// Returns the record of a piece as it is now, for those who change it, or look whether
    /// somebody needs it.
    ///
    /// # Errors
    ///
    /// When the store fails, or the record is damaged.
    async fn piece_find(&self, piece: Uuid) -> Result<Option<FoundPiece>, Error>;

    /// Writes the record of a piece, if it is still as it was `found`, or if there is still none.
    /// Returns whether it says this now. The data of the piece is there since `started`, and nothing
    /// is written later than `limit` after that. Whoever changes a record keeps its holders.
    ///
    /// # Errors
    ///
    /// [`Error::TooSlow`] after that, [`Error::NotUpgraded`] as long as older versions may read it,
    /// or when the store fails. It may be written all the same then.
    async fn piece_put(
        &self,
        piece: Uuid,
        record: &PieceRecord,
        found: Option<&FoundPiece>,
        started: Stopwatch,
        limit: Duration,
    ) -> Result<bool, Error>;

    /// Deletes the record of a piece, if it is still as it was `found`. Returns whether it was.
    ///
    /// # Errors
    ///
    /// When the store fails. It may be deleted all the same.
    async fn piece_delete(&self, piece: Uuid, found: &FoundPiece) -> Result<bool, Error>;

    /// Returns the records of up to `limit` pieces, from where the last page says.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn piece_walk(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(Uuid, PieceRecord)>, Error>;
}

fn key_of(piece: Uuid) -> String {
    format!("{ALL}{piece}")
}

impl<S: Meta + Records> Pieces for RecordCatalog<S> {
    async fn piece_get(&self, piece: Uuid, read: Read) -> Result<Option<PieceRecord>, Error> {
        let key = key_of(piece);
        self.read(&key, read).await?.map(|value| PieceRecord::decode(&key, &value)).transpose()
    }

    fn piece_known(&self, piece: Uuid) -> Option<PieceRecord> {
        let key = key_of(piece);
        // One that is damaged is as good as none, and whoever asks the store hears of it
        self.store.record_known(&key).and_then(|value| PieceRecord::decode(&key, &value).ok())
    }

    async fn piece_find(&self, piece: Uuid) -> Result<Option<FoundPiece>, Error> {
        let key = key_of(piece);
        let Some((StoredRecord { value: stored, version, .. }, changed_ms)) =
            self.store.record_get_dated(&key).await?
        else {
            return Ok(None);
        };
        Ok(Some(FoundPiece { record: PieceRecord::decode(&key, &stored)?, changed_ms, version, stored }))
    }

    async fn piece_put(
        &self,
        piece: Uuid,
        record: &PieceRecord,
        found: Option<&FoundPiece>,
        started: Stopwatch,
        limit: Duration,
    ) -> Result<bool, Error> {
        if self.store.config_get(CLUSTER_FORMAT).await? < VALUE_FORMAT {
            return Err(Error::NotUpgraded);
        }
        let old = found.map(|found| &found.stored[..]).unwrap_or_default();
        let (key, value) = (key_of(piece), record.encode(old));
        // Right before the write, as this process may have stood still
        if started.elapsed() >= limit {
            return Err(Error::TooSlow);
        }
        let expected = found.map(|found| found.version);
        if self.store.record_put(&key, value.clone(), expected).await?.is_some() {
            return Ok(true);
        }
        // It may be our own write, whose answer was lost
        Ok(self.store.record_get(&key).await?.is_some_and(|now| now.value == value))
    }

    async fn piece_delete(&self, piece: Uuid, found: &FoundPiece) -> Result<bool, Error> {
        Ok(self.store.record_delete(&key_of(piece), found.version).await?)
    }

    async fn piece_walk(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(Uuid, PieceRecord)>, Error> {
        let read = |stored: &StoredRecord| {
            let id = stored.key[ALL.len()..].parse().map_err(|error| ouroblob_meta::Error::Invalid {
                key: stored.key.clone(),
                reason: format!("it is not the id of a piece: {error}"),
            })?;
            Ok((id, PieceRecord::decode(&stored.key, &stored.value)?))
        };
        self.walk_page((ALL, &key::after(ALL)), start, limit, read).await
    }
}

/// Returns the entry of a key that gets numbers in the index of [pieces](PIECES), for this piece of
/// its value. Whoever writes the key has to give it, each time.
pub fn piece_index(piece: Uuid) -> (String, String) {
    (PIECES.to_owned(), piece.to_string())
}

/// Returns the values of all keys with numbers that have a piece. There can be two, if a write was
/// repeated.
///
/// # Errors
///
/// When the store fails, or one of the values is damaged. Then nobody knows whether there are more.
pub async fn numbered_values(
    keys: &impl Keys,
    piece: Uuid,
    partition: Option<&str>,
) -> Result<Vec<ValueRecord>, Error> {
    let (index, start) = piece_index(piece);
    let place = KeyPlace { partition: partition.map(str::to_owned), index: Some(index) };
    let end = key::after(&start);
    let mut found = keys.scan(&start, &end, &place).await?;
    let mut values = Vec::new();
    while let Some(record) = found.try_next().await? {
        values.push(ValueRecord::decode(&record.key, &record.value)?);
    }
    Ok(values)
}

impl ValueRecord {
    /// Reads an object as a value with one piece. Nothing if it is from an upload: where its data
    /// is, only the records of its parts say.
    pub fn of_object(object: &ObjectRecord) -> Option<Self> {
        let Contents::Chunks(chunks) = &object.contents else { return None };
        let extents = chunks.iter().cloned().map(Into::into).collect();
        let pieces = vec![Piece { id: object.id, size: object.size, extents }];
        Some(Self { attributes: object.metadata.clone(), pieces, indexes: Vec::new(), partition: None })
    }
}

#[cfg(test)]
#[path = "tests/piece.rs"]
mod tests;
