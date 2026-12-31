//! Whether a place on a disk still has data of a value that somebody needs.

use std::time::Duration;

use ouroblob_meta::KeyPlace;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Chunk;
use crate::Error;
use crate::Extent;
use crate::Holder;
use crate::PieceRecord;
use crate::Pieces;
use crate::ValueOwner;
use crate::ValueRecord;
use crate::numbered_values;

/// What the records say about a place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// It is one of those of this chunk, which a key still needs.
    Used(Chunk),
    /// Nobody needs what is there. That can only be said after a second look, and once all that
    /// keeps a namespace from looking empty is still there.
    Unused,
    /// Nobody can tell, so it has to stay as it is.
    Unclear,
}

impl Place {
    /// Finds out about a place that says it has data of this piece. `keys` has what was found under
    /// every key that may have the piece: the one that the chunk names, and all
    /// [holders](Holder). `found` is the record of the piece and when it was written last, and
    /// `old_ms` is `min_age` before the look began.
    fn of_piece(
        offset: Offset,
        piece: Uuid,
        found: Option<(&PieceRecord, u64)>,
        keys: &[Option<ValueRecord>],
        old_ms: u64,
    ) -> Self {
        // While a piece goes from one key to another, none of them has it
        let is_new = found.is_some_and(|(_, changed_ms)| changed_ms > old_ms);
        let listed = keys.iter().flatten().flat_map(|value| &value.pieces).filter(|other| other.id == piece);
        let mut listed = listed.peekable();
        if listed.peek().is_none() {
            return if is_new { Self::Unclear } else { Self::Unused };
        }
        match found {
            Some((record, _)) => Self::among(offset, &record.extents, is_new),
            // Without a record, it is still where it was first
            None => listed
                .map(|piece| {
                    // There were too many for the record of the key, so another one had them
                    let is_lost = piece.extents.is_empty() && piece.size > 0;
                    if is_lost { Self::Unclear } else { Self::among(offset, &piece.extents, false) }
                })
                .fold(Self::Unused, Self::or),
        }
    }

    /// Looks for a place among the current ones of a piece. If they have just changed, a reader may
    /// still go by those from before.
    fn among(offset: Offset, extents: &[Extent], is_new: bool) -> Self {
        let extent = extents.iter().find(|extent| extent.chunk.offsets.contains(&offset));
        match extent {
            // Nobody writes one yet that is only a part of its chunk
            Some(Extent { chunk, start: 0, size }) if *size == chunk.length => Self::Used(chunk.clone()),
            Some(_) => Self::Unclear,
            None if is_new => Self::Unclear,
            None => Self::Unused,
        }
    }

    /// What two pieces or keys say together: it is used if one of them needs it.
    pub fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unclear, _) | (_, Self::Unclear) => Self::Unclear,
            (Self::Used(one), Self::Used(other)) if one != other => Self::Unclear,
            (Self::Used(chunk), _) | (_, Self::Used(chunk)) => Self::Used(chunk),
            (Self::Unused, Self::Unused) => Self::Unused,
        }
    }
}

/// Looks whether somebody needs what is at a place, by the owner of the chunk there. `old_ms` is
/// `min_age` before the look began, by the clock of the store. `keys` finds the keys of users in the
/// namespace with an id: nothing if there is no such namespace here.
///
/// Whoever deletes something because it isn't used has to look a second time later, and see that
/// no namespace has lost anything since.
///
/// # Errors
///
/// When a store fails, or a record is damaged. Nobody can tell then.
pub async fn place_find<K: Keys>(
    pieces: &impl Pieces,
    keys: impl AsyncFn(Uuid) -> Result<Option<K>, Error>,
    owner: &ValueOwner<'_>,
    offset: Offset,
    old_ms: u64,
) -> Result<Place, Error> {
    let value = async |namespace, key: &str, partition: Option<&str>| {
        let Some(keys) = keys(namespace).await? else { return Ok::<_, Error>(None) };
        let place = KeyPlace { partition: partition.map(str::to_owned), index: None };
        let found = keys.get(key, Nearest::Equal, &place).await?;
        Ok(Some(found.map(|found| ValueRecord::decode(&found.key, &found.value)).transpose()?))
    };
    let mut place = Place::Unused;
    for piece in &owner.pieces {
        let found = pieces.piece_find(*piece).await?;
        let mut values = Vec::new();
        if owner.is_numbered {
            let Some(keys) = keys(owner.namespace).await? else { return Ok(Place::Unclear) };
            let numbered = numbered_values(&keys, *piece, owner.partition).await?;
            values.extend(numbered.into_iter().map(Some));
        } else {
            let Some(value) = value(owner.namespace, owner.key, owner.partition).await? else {
                return Ok(Place::Unclear);
            };
            values.push(value);
        }
        for Holder { namespace, partition, key } in found.iter().flat_map(|found| &found.record.holders) {
            let Some(value) = value(*namespace, key, partition.as_deref()).await? else {
                return Ok(Place::Unclear);
            };
            values.push(value);
        }
        // It may have gone from a key that was read late to one that was read early
        let now = pieces.piece_find(*piece).await?.map(|now| now.version);
        if now != found.as_ref().map(|found| found.version) {
            return Ok(Place::Unclear);
        }
        let found = found.as_ref().map(|found| (&found.record, found.changed_ms));
        place = place.or(Place::of_piece(offset, *piece, found, &values, old_ms));
    }
    Ok(place)
}

/// Replaces the places of a chunk by new ones, in the record of its piece and never in that of a
/// key. The new copies are there since `started`, and nothing is written later than `limit` after
/// that. Returns whether they count now. If not, the chunk isn't where it was, or nobody needs it.
///
/// # Errors
///
/// [`Error::TooSlow`] after that, or when a store fails or a record is damaged. The new places may
/// count all the same then, so the old copies have to stay as well.
pub async fn place_move<K: Keys>(
    pieces: &impl Pieces,
    keys: impl AsyncFn(Uuid) -> Result<Option<K>, Error>,
    owner: &ValueOwner<'_>,
    (old, new): (&[Offset], &[Offset]),
    started: Stopwatch,
    limit: Duration,
) -> Result<bool, Error> {
    // Nobody writes a chunk yet with data of several pieces, so it stays where it is
    let [piece] = owner.pieces[..] else { return Ok(false) };
    loop {
        let found = pieces.piece_find(piece).await?;
        let mut record = match &found {
            Some(found) => found.record.clone(),
            None => {
                // Without a record it has only the key that the chunk names, or one with numbers
                let Some(keys) = keys(owner.namespace).await? else { return Ok(false) };
                let values = if owner.is_numbered {
                    numbered_values(&keys, piece, owner.partition).await?
                } else {
                    let place = KeyPlace { partition: owner.partition.map(str::to_owned), index: None };
                    let found = keys.get(owner.key, Nearest::Equal, &place).await?;
                    let value = found.map(|found| ValueRecord::decode(&found.key, &found.value));
                    value.transpose()?.into_iter().collect()
                };
                let mut listed = values.into_iter().flat_map(|value| value.pieces);
                let Some(listed) = listed.find(|other| other.id == piece) else { return Ok(false) };
                PieceRecord { extents: listed.extents, holders: Vec::new() }
            }
        };
        let is_whole = |extent: &Extent| (extent.start, extent.size) == (0, extent.chunk.length);
        let mut chunks = record.extents.iter_mut().filter(|extent| is_whole(extent));
        let Some(extent) = chunks.find(|extent| extent.chunk.offsets == old) else {
            return Ok(record.extents.iter().any(|extent| extent.chunk.offsets == new));
        };
        extent.chunk.offsets = new.to_vec();
        // Otherwise another chunk of the piece has moved, or got a late copy
        if pieces.piece_put(piece, &record, found.as_ref(), started, limit).await? {
            return Ok(true);
        }
    }
}

#[cfg(test)]
#[path = "tests/place.rs"]
mod tests;
