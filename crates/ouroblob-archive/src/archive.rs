use std::ops::Range;

use bytes::Bytes;
use futures_util::future::try_join;
use ouroblob_shelf::ChunkRange;
use ouroblob_types::Offset;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::Bucket;
use crate::Error;

/// With less than this between them, two parts of a chunk are read at once.
const GAP: u64 = 256 << 10;

/// A shelf whose volumes are objects in a bucket, with the same bytes as on a disk. Clones
/// share the connections.
#[derive(Clone, Debug)]
pub struct Archive {
    bucket: Bucket,
    /// What the names of all its objects start with.
    prefix: String,
}

impl Archive {
    /// Finds the archive with this id. Its objects are in the bucket, and their names start
    /// with `prefix`.
    pub fn new(bucket: Bucket, prefix: &str, uuid: Uuid) -> Self {
        Self { bucket, prefix: format!("{prefix}{uuid}/") }
    }

    /// Returns the name of the object that is a volume.
    pub fn volume_name(&self, volume: VolumeId) -> String {
        format!("{}{:020}", self.prefix, volume.get())
    }

    /// Reads a range of the data of a chunk, which has so many bytes in all and this CRC32C.
    /// It reads and checks little more than the range.
    ///
    /// # Errors
    ///
    /// - [`Error::NotFound`] when the volume isn't there now.
    /// - [`Error::Damaged`] when the chunk is not as it was written, or is another one.
    /// - What else a [`Bucket`] says.
    pub async fn chunk_read(
        &self,
        offset: Offset,
        length: u64,
        crc32c: u32,
        range: Range<u64>,
    ) -> Result<Bytes, Error> {
        let damaged = |reason: String| Error::Damaged(format!("{offset}: {reason}"));
        let name = self.volume_name(offset.volume);
        let end = offset.position.checked_add(ouroblob_shelf::Chunk::max_size(length));
        let part = ChunkRange::new(length, range).filter(|_| end.is_some());
        let part = part.ok_or_else(|| damaged("no chunk can have that".to_owned()))?;
        let read = async |range: Range<u64>| {
            self.bucket.read(&name, offset.position + range.start..offset.position + range.end).await
        };
        let (head, data) = (part.head(), part.data());
        let mut is_again = false;
        loop {
            let (head, data) = if data.start - head.end < GAP {
                let all = read(head.start..data.end).await?;
                let at = |end: u64| all.len().min(end as usize);
                // By its full name, as compio adds a method that hides it
                (Bytes::slice(&all, ..at(head.end)), Bytes::slice(&all, at(data.start)..))
            } else {
                try_join(read(head.clone()), read(data.clone())).await?
            };
            match part.check(offset, crc32c, &head, &data) {
                Ok(data) => return Ok(data),
                // It may have happened on the way
                Err(_) if !is_again => is_again = true,
                Err(error) => return Err(damaged(error.to_string())),
            }
        }
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/archive.rs"]
mod tests;
