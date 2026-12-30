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
use crate::restored::Way;
use crate::watched::Watched;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Reads a chunk from the first of its copies that is good, or restores it. It is always
    /// the one that the catalog lists, also if a disk was put back to an older state and has
    /// others there now.
    pub(crate) async fn chunk_fetch(&self, chunk: &Chunk) -> Result<Bytes, Error> {
        let mut last = Error::NoCopy;
        let there = chunk.offsets.iter().filter(|offset| !self.crashes.is_missing(offset));
        let (good, others): (Vec<_>, Vec<_>) = there.partition(|offset| self.nodes.can_read(offset.shelf));
        for offset in good {
            match self.copy_read(&self.nodes, chunk, offset).await {
                Ok(data) => return Ok(data),
                Err(error) => last = error,
            }
        }
        for offset in &chunk.offsets {
            match self.copy_restore(chunk, *offset).await {
                Ok(Some(data)) => return Ok(data),
                Ok(None) => {}
                Err(error) => last = error,
            }
        }
        // Their nodes have failed a moment ago, but nobody else has it
        for offset in others {
            match self.copy_read(&self.nodes.patient(), chunk, offset).await {
                Ok(data) => return Ok(data),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn copy_read(&self, nodes: &Watched<N>, chunk: &Chunk, offset: Offset) -> Result<Bytes, Error> {
        self.rate.take(chunk.length).await;
        let read = nodes.chunk_read(offset, chunk.crc32c).await;
        let data = read.and_then(|data| check_data(chunk, offset, data));
        data.inspect_err(|error| tracing::debug!(%offset, %error, "can't read a copy"))
    }

    /// Restores a chunk from the other volumes of its group, if it is in one.
    async fn copy_restore(&self, chunk: &Chunk, offset: Offset) -> Result<Option<Bytes>, Error> {
        let find = async || self.catalog.group_find(offset.shelf, offset.volume, Read::Fresh).await;
        let group = self.again.call(find).await?;
        let Some(group) = group else { return Ok(None) };
        let Some(number) = group.number_of(offset.shelf, offset.volume) else { return Ok(None) };
        let Some(volume) = group.data.get(number) else { return Ok(None) };
        // Nobody knows how long the owner is that comes after the data
        let most = ouroblob_shelf::Chunk::max_size(chunk.length);
        let end = volume.length.min(offset.position.saturating_add(most));
        let restored = self.chunk_restore(&group, number, offset.position..end, Way::Direct).await;
        let restored = restored.chunk.ok_or(Error::NotRestored { offset })?;
        check_data(chunk, offset, restored.data.unwrap_or_default()).map(Some)
    }
}

/// Returns the data that was found at an offset if it is that of the chunk.
pub(crate) fn check_data(chunk: &Chunk, offset: Offset, data: Bytes) -> Result<Bytes, Error> {
    let is_it = data.len() as u64 == chunk.length && crc32c(&data) == chunk.crc32c;
    if is_it { Ok(data) } else { Err(Error::OtherChunk { offset }) }
}
