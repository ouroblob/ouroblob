//! What is done with chunks.

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_types::Offset;

use crate::Chunk;
use crate::ChunkOwner;
use crate::Contents;
use crate::Error;
use crate::RecordCatalog;
use crate::encoding::encode_object;
use crate::encoding::encode_part;
use crate::key;

fn lists(chunks: &[Chunk], offset: Offset) -> bool {
    chunks.iter().any(|chunk| chunk.offsets.contains(&offset))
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
    pub(crate) async fn chunk_is_used(&self, owner: &ChunkOwner, offset: Offset) -> Result<bool, Error> {
        let key = owner.as_str();
        let Some((upload, number)) = key::parse_part(key) else {
            let found = self.object_find(key).await?.map(|found| found.object.contents);
            return Ok(matches!(found, Some(Contents::Chunks(chunks)) if lists(&chunks, offset)));
        };
        let Some((part, _)) = self.part_find(key).await? else { return Ok(false) };
        if !part.versions.iter().any(|version| lists(&version.record.part.chunks, offset)) {
            return Ok(false);
        }
        // The upload first: it only goes away once the object is there
        if self.upload_find(&part.object, upload).await?.is_some() {
            return Ok(true);
        }
        let found = self.object_find(&part.object).await?.map(|found| found.object);
        let etag = found.as_ref().and_then(|object| object.part_etag(upload, number));
        let version = etag.and_then(|etag| part.sealed(etag));
        Ok(version.is_some_and(|version| lists(&version.record.part.chunks, offset)))
    }

    pub(crate) async fn chunk_replace(
        &self,
        owner: &ChunkOwner,
        old: &[Offset],
        new: &[Offset],
    ) -> Result<bool, Error> {
        let key = owner.as_str();
        loop {
            let (moved, value, version) = if key::parse_part(key).is_some() {
                let Some((mut part, stored)) = self.part_find(key).await? else { return Ok(false) };
                let chunks = part.versions.iter_mut().flat_map(|version| &mut version.record.part.chunks);
                (move_chunk(chunks, old, new), encode_part(&part), stored.version)
            } else {
                let Some(mut found) = self.object_find(key).await? else { return Ok(false) };
                let Contents::Chunks(chunks) = &mut found.object.contents else { return Ok(false) };
                let moved = move_chunk(chunks.iter_mut(), old, new);
                (moved, encode_object(&found.object), found.stored.version)
            };
            match moved {
                Moved::Before => return Ok(true),
                Moved::Unknown => return Ok(false),
                Moved::Now => {}
            }
            if self.store.record_put(key, value, Some(version)).await?.is_some() {
                return Ok(true);
            }
        }
    }
}
