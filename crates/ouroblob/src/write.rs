//! What all writes of keys do.

use std::time::Duration;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Piece;
use ouroblob_catalog::PieceRecord;
use ouroblob_catalog::Pieces;
use ouroblob_catalog::ValueRecord;
use ouroblob_catalog::piece_index;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::Nearest;
use ouroblob_meta::VALUE_REPLICAS;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Error;
use crate::PutResult;
use crate::Result;
use crate::Value;
use crate::chunk_writer::ChunkWriter;
use crate::chunk_writer::LateChunks;
use crate::chunk_writer::LateOwner;
use crate::chunk_writer::Written;
use crate::objects;
use crate::ouroblob::Inner;
use crate::value::Data;

/// With more chunks, a piece has a record of its own from the start, so that of the key stays small.
const MAX_LISTED: usize = 16;
/// The most bytes in a record of a key: its attributes, its indexes, and where the data is. Oxia
/// takes up to 4 MiB in one call.
const MAX_RECORD: usize = 1 << 20;
/// How often to write a key if no answer comes. Each time takes up to 30 seconds.
const TRIES: usize = 3;
/// The client of Oxia repeats a write by itself when a connection breaks, but not sooner than this.
/// So what is answered earlier was only sent once.
pub(crate) const REPEATED_AFTER: Duration = Duration::from_millis(100);

/// A piece that is stored, but that no key has yet.
pub(crate) struct NewPiece {
    pub(crate) piece: Piece,
    /// When its data was written, at the earliest.
    pub(crate) started: Stopwatch,
    /// For the copies that come later. Without a key, they aren't needed.
    pub(crate) late_owner: LateOwner,
    pub(crate) late: LateChunks,
}

/// What has become of a write that others may have been in the way of.
pub(crate) enum KeyWrite {
    Done(PutResult),
    /// Others were faster, so it was never there, and never will be. This is there now.
    Changed(Option<KeyRecord>),
}

/// Refuses a record that Oxia wouldn't take, before nobody knows whether it has.
fn check_size(put: &KeyPut) -> Result<()> {
    let size = put.value.len() + put.indexes.iter().map(|(name, key)| name.len() + key.len()).sum::<usize>();
    if size > MAX_RECORD {
        let reason = format!("the attributes and indexes take {size} bytes, but at most {MAX_RECORD} fit");
        return Err(Error::Invalid(reason));
    }
    Ok(())
}

/// Returns what is stored under a key, unless somebody else has written it.
pub(crate) fn value_of(found: &KeyRecord) -> Option<ValueRecord> {
    ValueRecord::decode(&found.key, &found.value).ok()
}

impl Inner {
    /// Stores the data of a value as a piece with this id.
    pub(crate) async fn piece_write(&self, owner: &ChunkOwner, id: Uuid, value: Value) -> Result<NewPiece> {
        let replicas = self.meta.config_get(VALUE_REPLICAS).await?.get();
        let (nodes, buffers) = (self.client.nodes.clone(), self.client.buffers.clone());
        let mut chunks = ChunkWriter::new(nodes, buffers, replicas, owner);
        match value.0 {
            Data::Whole(bytes) => chunks.write(bytes).await?,
            Data::Stream(mut pieces) => {
                while let Some(piece) = pieces.next().await {
                    chunks.write(piece.map_err(Error::Input)?).await?;
                }
            }
        }
        let started = chunks.started();
        let Written { size, chunks, late } = chunks.finish().await?;
        let extents: Vec<_> = chunks.into_iter().map(Into::into).collect();
        // Once no chunk names the key any more, its record is the only thing that does
        let holders = owner.as_value().iter().map(Into::into).collect();
        let record = PieceRecord { extents: extents.clone(), holders };
        let (mut piece, mut stored) = (Piece { id, size, extents }, None);
        if piece.extents.len() > MAX_LISTED {
            if !self.client.catalog.piece_put(id, &record, None, started, MAX_WRITE_TIME).await? {
                return Err(Error::Unavailable("another piece has the same id".to_owned()));
            }
            stored = Some(record.clone());
            piece.extents.clear();
        }
        Ok(NewPiece { piece, started, late_owner: LateOwner::Piece { id, record, stored }, late })
    }

    /// Writes a key over the record `before`, or if there is none, as `put` says. If no answer
    /// comes, it looks for this `write`, and tries again as long as `before` is still there. The data
    /// is there since `started`.
    ///
    /// # Errors
    ///
    /// [`Error::Unknown`] if it may have been there before others have changed the key.
    pub(crate) async fn key_write(
        &self,
        put: &KeyPut,
        before: Option<&KeyRecord>,
        write: Uuid,
        started: Stopwatch,
    ) -> Result<KeyWrite> {
        check_size(put)?;
        let place = KeyPlace { partition: put.partition.clone(), index: None };
        // Whether it may be done although no answer says so, by any of the tries
        let (mut is_in_doubt, mut failure) = (false, None);
        for _ in 0..TRIES {
            // Each time, as what no key has for so long may be deleted
            if started.elapsed() >= MAX_WRITE_TIME {
                break;
            }
            let asked = Stopwatch::start();
            match self.keys.put(put.clone()).await {
                Ok(Some((key, version))) => {
                    return Ok(KeyWrite::Done(PutResult { key, version: version.into() }));
                }
                Ok(None) => is_in_doubt |= asked.elapsed() >= REPEATED_AFTER,
                Err(error @ (MetaError::NotDone(_) | MetaError::Closed)) if !is_in_doubt => {
                    return Err(Error::of_write(error));
                }
                Err(error) => {
                    is_in_doubt = true;
                    failure = Some(error.to_string());
                }
            }
            let found = self.keys.get(&put.key, Nearest::Equal, &place).await;
            let found = found.map_err(|error| Error::Unknown(error.to_string()))?;
            let now = found.as_ref().and_then(value_of);
            if let Some(found) = found.as_ref()
                && now.as_ref().is_some_and(|now| now.write == write)
            {
                let (key, version) = (found.key.clone(), found.version.clone().into());
                return Ok(KeyWrite::Done(PutResult { key, version }));
            }
            if now.as_ref().is_some_and(|now| now.replaced.contains(&write)) {
                let reason = "it was done, but no answer came, and others have changed the key since";
                return Err(Error::Unknown(reason.to_owned()));
            }
            // If all writes since `before` are known, there was no room for ours
            let was_never_there = before
                .and_then(value_of)
                .zip(now)
                .is_some_and(|(before, now)| now.replaced.contains(&before.write));
            if !is_in_doubt || was_never_there {
                return Ok(KeyWrite::Changed(found));
            }
            // If there was nothing, that doesn't tell: it may be written and deleted since
            if before.is_none()
                || found.map(|found| found.version.id) != before.map(|before| before.version.id)
            {
                let failure = failure.unwrap_or_else(|| "no answer came at first".to_owned());
                return Err(Error::Unknown(format!("others have changed the key since: {failure}")));
            }
        }
        Err(match failure {
            Some(failure) => Error::Unknown(failure),
            None => objects::Error::TooSlow.into(),
        })
    }

    /// Writes a key that gets numbers. Oxia takes no condition for that, so if no answer comes, it
    /// only looks for the key by its piece. The data is there since `started`.
    pub(crate) async fn numbered_write(
        &self,
        put: &KeyPut,
        piece: Uuid,
        started: Stopwatch,
    ) -> Result<PutResult> {
        check_size(put)?;
        if started.elapsed() >= MAX_WRITE_TIME {
            return Err(objects::Error::TooSlow.into());
        }
        let asked = Stopwatch::start();
        let done = self.keys.put(put.clone()).await;
        if let Err(error @ (MetaError::NotDone(_) | MetaError::Closed)) = done {
            return Err(Error::of_write(error));
        }
        if let Ok(Some((key, version))) = &done
            && asked.elapsed() < REPEATED_AFTER
        {
            return Ok(PutResult { key: key.clone(), version: version.clone().into() });
        }
        let found = self.piece_keys(put.partition.as_deref(), piece).await;
        let found = found.map_err(|error| Error::Unknown(error.to_string()))?;
        // The client of Oxia may have written it twice
        if let Some(first) = found.into_iter().next() {
            if value_of(&first).is_some_and(|value| value.write == piece) {
                return Ok(PutResult { key: first.key, version: first.version.into() });
            }
            let is_answered = matches!(&done, Ok(Some((key, _))) if *key == first.key);
            if !is_answered {
                let reason = format!("it is there as {:?}, but others have changed that since", first.key);
                return Err(Error::Unknown(reason));
            }
        }
        match done {
            // Somebody has replaced or deleted it already
            Ok(Some((key, version))) => Ok(PutResult { key, version: version.into() }),
            Ok(None) => Err(Error::Unknown("Oxia has asked for a condition".to_owned())),
            Err(error) => Err(Error::of_write(error)),
        }
    }

    /// Returns the keys with numbers that have this piece, the first one first.
    pub(crate) async fn piece_keys(&self, partition: Option<&str>, piece: Uuid) -> Result<Vec<KeyRecord>> {
        let (index, start) = piece_index(piece);
        let place = KeyPlace { partition: partition.map(str::to_owned), index: Some(index) };
        let found = self.keys.scan(&start, &format!("{start}~"), &place).await?;
        let mut found: Vec<_> = found.try_collect().await?;
        found.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(found)
    }
}
