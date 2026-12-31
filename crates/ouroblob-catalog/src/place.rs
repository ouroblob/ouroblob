//! Whether a place on a disk still has data of a value that somebody needs, and how that data moves.

use std::collections::BTreeSet;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::Nearest;
use ouroblob_meta::PIECES;
use ouroblob_meta::Records;
use ouroblob_meta::namespace_given_up;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Chunk;
use crate::ChunkOwner;
use crate::Error;
use crate::Extent;
use crate::FoundPiece;
use crate::Holder;
use crate::Piece;
use crate::PieceRecord;
use crate::Pieces;
use crate::RecordCatalog;
use crate::ValueOwner;
use crate::ValueRecord;
use crate::WalkPage;
use crate::numbered_values;

/// How many records of pieces are read at the same time.
const LOOKUPS: usize = 32;

/// What the records say about a place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// It is one of those of this chunk, which a key still needs.
    Used(Chunk),
    /// The data is somewhere else now, or no key has it any more, so nobody has to save this. But
    /// its record is so new that somebody may still read it here, or another key get it.
    Left,
    /// Nobody needs what is there. That can only be said after a second look, and once all that
    /// keeps a namespace from looking empty is still there.
    Unused,
    /// Nobody can tell, so it has to stay as it is.
    Unclear,
}

impl Place {
    /// Finds out about a place that says it has data of this piece. `values` are those of all keys
    /// that may have the piece: the one that the chunk names, and all [holders](Holder). `found` is
    /// the record of the piece and when it was written last, and `old_ms` is `min_age` before the
    /// look began.
    fn of_piece(
        offset: Offset,
        piece: Uuid,
        found: Option<(&PieceRecord, u64)>,
        values: &[ValueRecord],
        old_ms: u64,
    ) -> Self {
        // While a piece goes from one key to another, none of them has it
        let is_new = found.is_some_and(|(_, changed_ms)| changed_ms > old_ms);
        let mut listed = values.iter().flat_map(|value| &value.pieces).filter(|other| other.id == piece);
        let Some(first) = listed.next() else { return if is_new { Self::Left } else { Self::Unused } };
        // Without a record, it is still where it was first
        let extents = found.map_or(&first.extents, |(record, _)| &record.extents);
        if extents.is_empty() && first.size > 0 {
            // They were too many for the record of the key, and the one that had them is lost
            return Self::Unclear;
        }
        match extents.iter().find(|extent| extent.chunk.offsets.contains(&offset)) {
            Some(extent) if is_whole(extent) => Self::Used(extent.chunk.clone()),
            // Nobody writes one yet that is only a part of its chunk
            Some(_) => Self::Unclear,
            None if is_new => Self::Left,
            None => Self::Unused,
        }
    }

    /// What two pieces of a chunk say together: it is used if one of them is.
    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unclear, _) | (_, Self::Unclear) => Self::Unclear,
            (Self::Used(one), Self::Used(other)) if one != other => Self::Unclear,
            (Self::Used(chunk), _) | (_, Self::Used(chunk)) => Self::Used(chunk),
            (Self::Left, _) | (_, Self::Left) => Self::Left,
            (Self::Unused, Self::Unused) => Self::Unused,
        }
    }
}

fn is_whole(extent: &Extent) -> bool {
    (extent.start, extent.size) == (0, extent.chunk.length)
}

/// A piece of a value, as whoever goes over all values finds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalkedPiece {
    /// The owner of its chunks.
    pub owner: ChunkOwner,
    /// Its chunks where they are now.
    pub chunks: Vec<Chunk>,
    /// When somebody has said that last, in milliseconds since 1970.
    pub written_ms: u64,
}

/// What the compactor asks about the data of values.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Values {
    /// Returns the ids of all namespaces that keys with data can be in.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn value_namespaces(&self) -> Result<Vec<Uuid>, Error>;

    /// Whether these namespaces and that of the cluster have lost nothing, as far as that shows.
    /// Whoever deletes something because no key has it asks this after reading the last key.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn values_are_whole(&self, namespaces: &BTreeSet<Uuid>) -> Result<bool, Error>;

    /// Whether a namespace was given up for good, so that no key in it needs any data.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn namespace_given_up(&self, namespace: Uuid) -> Result<bool, Error>;

    /// Looks whether somebody needs what is at a place, by the owner of the chunk there, which must
    /// be that of a value. `old_ms` is `min_age` before the look began, by the clock of the store.
    /// Also returns the ids of all namespaces that it has asked: each may have lost the key.
    ///
    /// # Errors
    ///
    /// When the store fails, or a record is damaged. Nobody can tell then.
    async fn place_find(
        &self,
        owner: &ChunkOwner,
        offset: Offset,
        old_ms: u64,
    ) -> Result<(Place, BTreeSet<Uuid>), Error>;

    /// Returns the pieces of about `limit` keys of a namespace, from where the last page says.
    ///
    /// # Errors
    ///
    /// When the store fails, or nobody knows the namespace.
    async fn value_walk(
        &self,
        namespace: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<WalkedPiece>, Error>;

    /// Returns the record of a piece if no key has it, and it was written last before `old_ms`. The
    /// same rules hold as for data.
    ///
    /// # Errors
    ///
    /// When the store fails, or a record is damaged.
    async fn piece_unneeded(&self, piece: Uuid, old_ms: u64) -> Result<Option<FoundPiece>, Error>;
}

impl From<&ValueOwner<'_>> for Holder {
    fn from(owner: &ValueOwner<'_>) -> Self {
        let ValueOwner { namespace, partition, key, is_numbered, .. } = *owner;
        Self { namespace, partition: partition.map(str::to_owned), key: key.to_owned(), is_numbered }
    }
}

impl<S: Meta + Records> RecordCatalog<S> {
    /// Returns the values of a key that may have a piece: one, or none, or two if it got numbers and
    /// was written twice. There is none either if its namespace was given up. Nothing if nobody knows
    /// the namespace.
    async fn holder_values(&self, holder: &Holder, piece: Uuid) -> Result<Option<Vec<ValueRecord>>, Error> {
        let Some(keys) = self.store.namespace_keys(holder.namespace).await? else {
            let is_given_up = namespace_given_up(&self.store, holder.namespace).await?;
            return Ok(is_given_up.then(Vec::new));
        };
        if holder.is_numbered {
            return numbered_values(&keys, piece, holder.partition.as_deref()).await.map(Some);
        }
        let place = KeyPlace { partition: holder.partition.clone(), index: None };
        let found = keys.get(&holder.key, Nearest::Equal, &place).await?;
        let value = found.map(|found| ValueRecord::decode(&found.key, &found.value)).transpose()?;
        Ok(Some(value.into_iter().collect()))
    }

    /// Replaces the places of a chunk by new ones, in the record of its piece and never in that of
    /// a key. Returns whether the new ones count now: see
    /// [`chunk_replace`](crate::Catalog::chunk_replace).
    pub(crate) async fn place_move(
        &self,
        owner: &ValueOwner<'_>,
        old: &[Offset],
        new: &[Offset],
        (started, limit): (Stopwatch, Duration),
    ) -> Result<bool, Error> {
        // Nobody writes a chunk yet with data of several pieces, so it stays where it is
        let [piece] = owner.pieces[..] else { return Ok(false) };
        let own = Holder::from(owner);
        loop {
            let found = self.piece_find(piece).await?;
            let mut record = match &found {
                Some(found) => found.record.clone(),
                None => {
                    let values = self.holder_values(&own, piece).await?.unwrap_or_default();
                    let mut listed = values.into_iter().flat_map(|value| value.pieces);
                    let Some(Piece { extents, .. }) = listed.find(|other| other.id == piece) else {
                        return Ok(false);
                    };
                    PieceRecord { extents, holders: Vec::new() }
                }
            };
            let mut whole = record.extents.iter_mut().filter(|extent| is_whole(extent));
            let Some(extent) = whole.find(|extent| extent.chunk.offsets == old) else {
                return Ok(record.extents.iter().any(|extent| extent.chunk.offsets == new));
            };
            extent.chunk.offsets = new.to_vec();
            // Nobody finds the key by the record otherwise, once the chunks that name it are gone.
            // A key with numbers has another name each time, but is found by the piece
            let is_own = |holder: &Holder| {
                let is_same = holder.key == own.key || own.is_numbered;
                *holder == Holder { key: holder.key.clone(), ..own.clone() } && is_same
            };
            if !record.holders.iter().any(is_own) {
                record.holders.push(own.clone());
            }
            // Otherwise another chunk of the piece has moved, or got a late copy
            if self.piece_put(piece, &record, found.as_ref(), started, limit).await? {
                return Ok(true);
            }
        }
    }

    /// Returns a piece of a value where it is now.
    async fn piece_walked(
        &self,
        namespace: Uuid,
        (key, version_ms): (&str, u64),
        value: &ValueRecord,
        piece: &Piece,
    ) -> Result<WalkedPiece, Error> {
        let is_numbered = value.indexes.iter().any(|(name, _)| name == PIECES);
        let partition = value.partition.as_deref();
        let owner = ValueOwner { namespace, pieces: vec![piece.id], partition, key, is_numbered };
        let owner = ChunkOwner::value(&owner)?;
        let found = self.piece_find(piece.id).await?;
        let extents = found.as_ref().map_or(&piece.extents, |found| &found.record.extents);
        if (extents.is_empty() && piece.size > 0) || !extents.iter().all(is_whole) {
            return Err(Error::Unclear(owner.to_string()));
        }
        let chunks = extents.iter().map(|extent| extent.chunk.clone()).collect();
        let changed_ms = found.map_or(0, |found| found.changed_ms);
        Ok(WalkedPiece { owner, chunks, written_ms: version_ms.max(changed_ms) })
    }
}

impl<S: Meta + Records> Values for RecordCatalog<S> {
    async fn value_namespaces(&self) -> Result<Vec<Uuid>, Error> {
        Ok(self.store.namespace_list().await?)
    }

    async fn values_are_whole(&self, namespaces: &BTreeSet<Uuid>) -> Result<bool, Error> {
        Ok(self.store.namespaces_are_whole(namespaces).await?)
    }

    async fn namespace_given_up(&self, namespace: Uuid) -> Result<bool, Error> {
        Ok(namespace_given_up(&self.store, namespace).await?)
    }

    async fn place_find(
        &self,
        owner: &ChunkOwner,
        offset: Offset,
        old_ms: u64,
    ) -> Result<(Place, BTreeSet<Uuid>), Error> {
        let value = owner.as_value().ok_or_else(|| Error::InvalidOwner(owner.to_string()))?;
        let (mut place, mut namespaces) = (Place::Unused, BTreeSet::new());
        for piece in &value.pieces {
            let found = self.piece_find(*piece).await?;
            let own = Holder::from(&value);
            let mut values = Vec::new();
            for holder in found.iter().flat_map(|found| &found.record.holders).chain([&own]) {
                namespaces.insert(holder.namespace);
                let Some(more) = self.holder_values(holder, *piece).await? else {
                    return Ok((Place::Unclear, namespaces));
                };
                values.extend(more);
            }
            // It may have gone from a key that was read late to one that was read early
            let now = self.piece_find(*piece).await?.map(|now| now.version);
            if now != found.as_ref().map(|found| found.version) {
                return Ok((Place::Unclear, namespaces));
            }
            let found = found.as_ref().map(|found| (&found.record, found.changed_ms));
            place = place.or(Place::of_piece(offset, *piece, found, &values, old_ms));
        }
        Ok((place, namespaces))
    }

    async fn value_walk(
        &self,
        namespace: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<WalkedPiece>, Error> {
        let keys = self.store.namespace_keys(namespace).await?;
        let keys = keys.ok_or(Error::UnknownNamespace(namespace))?;
        let mut records = keys.scan(start.unwrap_or_default(), "", &KeyPlace::default()).await?;
        // The same key can be there several times, with other partitions. The next page begins with
        // a key that is there, as only Oxia knows which one comes next
        let (mut page, mut next) = (Vec::<KeyRecord>::new(), None);
        while let Some(record) = records.try_next().await? {
            if page.len() >= limit && page.last().is_some_and(|last| last.key != record.key) {
                next = Some(record.key);
                break;
            }
            page.push(record);
        }
        let mut walked = WalkPage { found: Vec::new(), damaged: Vec::new(), next };
        let read = |record: &KeyRecord| ValueRecord::decode(&record.key, &record.value);
        let values: Vec<_> = page.iter().map(|record| (record, read(record))).collect();
        let mut pieces = Vec::new();
        for (record, value) in &values {
            match value {
                Ok(value) => {
                    let at = (record.key.as_str(), record.version.modified_ms);
                    let look = move |piece| self.piece_walked(namespace, at, value, piece);
                    pieces.extend(value.pieces.iter().map(look));
                }
                Err(error) => walked.damaged.push(Error::Unclear(error.to_string())),
            }
        }
        let mut pieces = stream::iter(pieces).buffered(LOOKUPS);
        while let Some(piece) = pieces.next().await {
            match piece {
                Ok(piece) => walked.found.push(piece),
                // The store itself has failed
                Err(Error::Meta(error)) if !matches!(error, ouroblob_meta::Error::Invalid { .. }) => {
                    return Err(error.into());
                }
                Err(error) => walked.damaged.push(error),
            }
        }
        Ok(walked)
    }

    async fn piece_unneeded(&self, piece: Uuid, old_ms: u64) -> Result<Option<FoundPiece>, Error> {
        let Some(found) = self.piece_find(piece).await? else { return Ok(None) };
        // Without a holder, only its chunks tell which key may have it
        if found.changed_ms > old_ms || found.record.holders.is_empty() {
            return Ok(None);
        }
        for holder in &found.record.holders {
            let values = self.holder_values(holder, piece).await?;
            if values.is_none_or(|values| values.iter().any(|value| value.has(piece))) {
                return Ok(None);
            }
        }
        let now = self.piece_find(piece).await?;
        Ok(now.filter(|now| now.version == found.version))
    }
}

#[cfg(test)]
#[path = "tests/place.rs"]
mod tests;
