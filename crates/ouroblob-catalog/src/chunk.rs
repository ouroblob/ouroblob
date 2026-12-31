//! What is done with chunks.

use std::time::Duration;

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::with_format;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::Chunk;
use crate::ChunkOwner;
use crate::Contents;
use crate::Error;
use crate::Place;
use crate::RecordCatalog;
use crate::Values;
use crate::encoding::PartVersion;
use crate::encoding::encode_object;
use crate::encoding::encode_part;
use crate::key;

/// Returns the chunk that has a copy there.
fn chunk_at(chunks: &[Chunk], offset: Offset) -> Option<&Chunk> {
    chunks.iter().find(|chunk| chunk.offsets.contains(&offset))
}

/// What a record has to do with a chunk whose copies are to change.
enum Moved {
    /// It has changed now.
    Now,
    /// It had the new copies before.
    Before,
    /// It doesn't have the chunk.
    Unknown,
}

fn move_chunk<'a>(chunks: impl Iterator<Item = &'a mut Chunk>, old: &[Offset], new: &[Offset]) -> Moved {
    let mut moved = Moved::Unknown;
    for chunk in chunks {
        if chunk.offsets == old {
            chunk.offsets = new.to_vec();
            return Moved::Now;
        }
        if chunk.offsets == new {
            moved = Moved::Before;
        }
    }
    moved
}

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn chunk_find(
        &self,
        owner: &ChunkOwner,
        offset: Offset,
    ) -> Result<Option<Chunk>, Error> {
        if owner.as_value().is_some() {
            // Nobody has said when the look began, so every change since counts as new
            return match self.place_find(owner, offset, 0).await?.0 {
                Place::Used(chunk) => Ok(Some(chunk)),
                Place::Left | Place::Unused => Ok(None),
                Place::Unclear => Err(Error::Unclear(owner.to_string())),
            };
        }
        let key = owner.as_str();
        let Some((upload, number)) = key::parse_part(key) else {
            let found = self.object_find(key).await?.map(|found| found.object.contents);
            let Some(Contents::Chunks(chunks)) = found else { return Ok(None) };
            return Ok(chunk_at(&chunks, offset).cloned());
        };
        let Some((part, _)) = self.part_find(key).await? else { return Ok(None) };
        let in_version = |version: &PartVersion| chunk_at(&version.record.part.chunks, offset).cloned();
        let Some(chunk) = part.versions.iter().find_map(in_version) else { return Ok(None) };
        // The upload first: it only goes away once the object is there
        if self.upload_find(&part.object, upload).await?.is_some() {
            return Ok(Some(chunk));
        }
        let found = self.object_find(&part.object).await?.map(|found| found.object);
        let etag = found.as_ref().and_then(|object| object.part_etag(upload, number));
        Ok(etag.and_then(|etag| part.sealed(etag)).and_then(in_version))
    }

    pub(crate) async fn chunk_replace(
        &self,
        owner: &ChunkOwner,
        old: &[Offset],
        new: &[Offset],
        started: Stopwatch,
        limit: Duration,
    ) -> Result<bool, Error> {
        self.chunk_move(owner, old, new, None, (started, limit)).await
    }

    /// Replaces the places of a chunk. The record has at least this format then.
    pub(crate) async fn chunk_move(
        &self,
        owner: &ChunkOwner,
        old: &[Offset],
        new: &[Offset],
        format: Option<u32>,
        (started, limit): (Stopwatch, Duration),
    ) -> Result<bool, Error> {
        if let Some(value) = owner.as_value() {
            return self.place_move(&value, old, new, (started, limit)).await;
        }
        let key = owner.as_str();
        loop {
            let (moved, value, version) = if key::parse_part(key).is_some() {
                let Some((mut part, stored)) = self.part_find(key).await? else { return Ok(false) };
                let chunks = part.versions.iter_mut().flat_map(|version| &mut version.record.part.chunks);
                (move_chunk(chunks, old, new), encode_part(&part, &stored.value), stored.version)
            } else {
                let Some(mut found) = self.object_find(key).await? else { return Ok(false) };
                let Contents::Chunks(chunks) = &mut found.object.contents else { return Ok(false) };
                let moved = move_chunk(chunks.iter_mut(), old, new);
                (moved, encode_object(&found.object, &found.stored.value), found.stored.version)
            };
            match moved {
                Moved::Before => return Ok(true),
                Moved::Unknown => return Ok(false),
                Moved::Now => {}
            }
            // Now, as this process may have stood still for days since it was called. The gap that
            // is left is the way of this one write to the store. Taking it back afterwards would
            // be worse: if it was in time and only the answer is late, the old copies may be gone
            if started.elapsed() >= limit {
                return Err(Error::TooSlow);
            }
            let value = match format {
                Some(format) => with_format(value, format),
                None => value,
            };
            if self.store.record_put(key, value, Some(version)).await?.is_some() {
                return Ok(true);
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/chunk.rs"]
pub(crate) mod tests;
