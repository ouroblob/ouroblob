use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_types::Offset;
use ouroblob_types::crc32c;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::restored::next_without;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Reads a chunk from the first of its copies that is good, or restores it. It is always
    /// the one that the catalog lists, also if a disk was put back to an older state and has
    /// others there now.
    pub(crate) async fn chunk_fetch(&self, chunk: &Chunk) -> Result<Bytes, Error> {
        let mut last = Error::NoCopy;
        for offset in &chunk.offsets {
            self.rate.take(chunk.length).await;
            let read = self.nodes.chunk_read(*offset, chunk.crc32c).await;
            match read.and_then(|data| check_data(chunk, *offset, data)) {
                Ok(data) => return Ok(data),
                Err(error) => {
                    tracing::debug!(%offset, %error, "can't read a copy");
                    last = error;
                }
            }
        }
        for offset in &chunk.offsets {
            match self.copy_restore(chunk, *offset).await {
                Ok(Some(data)) => return Ok(data),
                Ok(None) => {}
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    /// Restores a chunk from the other volumes of its group, if it is in one.
    async fn copy_restore(&self, chunk: &Chunk, offset: Offset) -> Result<Option<Bytes>, Error> {
        let group = self.catalog.group_find(offset.shelf, offset.volume, Read::Fresh).await?;
        let Some(group) = group else { return Ok(None) };
        let Some(number) = group.number_of(offset.shelf, offset.volume) else { return Ok(None) };
        let Some(volume) = group.data.get(number) else { return Ok(None) };
        // Nobody knows how long the owner is that comes after the data
        let most = ouroblob_shelf::Chunk::max_size(chunk.length);
        let end = volume.length.min(offset.position.saturating_add(most));
        let mut without = None;
        loop {
            let bytes = self.range_restore(&group, number, without, offset.position..end).await?;
            match ouroblob_shelf::Chunk::parse(offset, &bytes.into()) {
                Ok(restored) => {
                    return check_data(chunk, offset, restored.data.unwrap_or_default()).map(Some);
                }
                Err(error) => {
                    without = next_without(&group, number, without);
                    if without.is_none() {
                        return Err(Error::Damaged { volume: offset.into(), reason: error.to_string() });
                    }
                }
            }
        }
    }
}

/// Returns the data that was found at an offset if it is that of the chunk.
pub(crate) fn check_data(chunk: &Chunk, offset: Offset, data: Bytes) -> Result<Bytes, Error> {
    let is_it = data.len() as u64 == chunk.length && crc32c(&data) == chunk.crc32c;
    if is_it { Ok(data) } else { Err(Error::OtherChunk { offset }) }
}
