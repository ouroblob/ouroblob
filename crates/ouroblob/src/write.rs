//! What all writes of keys do.

use std::time::Duration;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Piece;
use ouroblob_catalog::PieceRecord;
use ouroblob_catalog::Pieces;
use ouroblob_catalog::piece_index;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::KeyVersion;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::Nearest;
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
    Changed {
        /// What is there now.
        found: Option<KeyRecord>,
        /// Whether it may have been done before others have changed it.
        was_ours: bool,
    },
}

impl Inner {
    /// Stores the data of a value as a piece with this id.
    pub(crate) async fn piece_write(&self, owner: &ChunkOwner, id: Uuid, value: Value) -> Result<NewPiece> {
        let replicas = self.meta.config_get(BUCKET_REPLICAS).await?.get();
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

    /// Writes a key over the version `before`, or if there is none, whatever `put` expects. If no
    /// answer comes, it looks whether what is there `is_ours`, and tries again if nothing has
    /// changed. The data is there since `started`.
    pub(crate) async fn key_write(
        &self,
        put: &KeyPut,
        before: Option<&KeyVersion>,
        is_ours: impl Fn(&KeyRecord) -> bool,
        started: Stopwatch,
    ) -> Result<KeyWrite> {
        let place = KeyPlace { partition: put.partition.clone(), index: None };
        let mut failure = None;
        for _ in 0..TRIES {
            // Each time, as what no key has for so long may be deleted
            if started.elapsed() >= MAX_WRITE_TIME {
                break;
            }
            let asked = Stopwatch::start();
            failure = match self.keys.put(put.clone()).await {
                Ok(Some((key, version))) => {
                    return Ok(KeyWrite::Done(PutResult { key, version: version.into() }));
                }
                Ok(None) => None,
                Err(error) => Some(error.to_string()),
            };
            let was_repeated = failure.is_some() || asked.elapsed() >= REPEATED_AFTER;
            let found = self.keys.get(&put.key, Nearest::Equal, &place).await;
            let found = found.map_err(|error| Error::Unknown(error.to_string()))?;
            if let Some(found) = found.as_ref().filter(|found| is_ours(found)) {
                let (key, version) = (found.key.clone(), found.version.clone().into());
                return Ok(KeyWrite::Done(PutResult { key, version }));
            }
            let now = found.as_ref().map(|found| &found.version);
            if failure.is_none() || now.map(|now| now.id) != before.map(|before| before.id) {
                // After a single write there was no room for ours
                let is_next = before.zip(now).is_some_and(|(before, now)| {
                    now.created_ms == before.created_ms && now.modifications == before.modifications + 1
                });
                return Ok(KeyWrite::Changed { was_ours: was_repeated && !is_next, found });
            }
        }
        Err(match failure {
            Some(failure) => Error::Unknown(failure),
            None => objects::Error::TooSlow.into(),
        })
    }

    /// Writes a key that gets numbers. Oxia takes no condition for that, so if no answer comes, it
    /// looks for the key by its piece. If there is none, it writes it again if it `can_be_twice`.
    /// The data is there since `started`.
    pub(crate) async fn numbered_write(
        &self,
        put: &KeyPut,
        piece: Uuid,
        started: Stopwatch,
        can_be_twice: bool,
    ) -> Result<PutResult> {
        let (index, start) = piece_index(piece);
        let (place, end) =
            (KeyPlace { partition: put.partition.clone(), index: Some(index) }, format!("{start}~"));
        let mut failure = None;
        for _ in 0..if can_be_twice { TRIES } else { 1 } {
            if started.elapsed() >= MAX_WRITE_TIME {
                break;
            }
            let asked = Stopwatch::start();
            let done = match self.keys.put(put.clone()).await {
                Ok(Some((key, version))) if failure.is_none() && asked.elapsed() < REPEATED_AFTER => {
                    return Ok(PutResult { key, version: version.into() });
                }
                Ok(done) => done,
                Err(error) => {
                    failure = Some(error.to_string());
                    None
                }
            };
            let look = async { self.keys.scan(&start, &end, &place).await?.try_collect::<Vec<_>>().await };
            let found = look.await.map_err(|error| Error::Unknown(error.to_string()))?;
            // Readers take the first one for the only one
            if let Some(first) = found.into_iter().min_by(|a, b| a.key.cmp(&b.key)) {
                return Ok(PutResult { key: first.key, version: first.version.into() });
            }
            // Somebody has replaced or deleted it already
            if let Some((key, version)) = done {
                return Ok(PutResult { key, version: version.into() });
            }
        }
        Err(match failure {
            Some(failure) => Error::Unknown(failure),
            None => objects::Error::TooSlow.into(),
        })
    }
}
