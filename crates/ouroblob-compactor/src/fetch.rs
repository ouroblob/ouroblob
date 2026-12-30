use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_shelf::Chunk;
use ouroblob_types::Offset;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::restored::next_without;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// reads a chunk from the first of its copies that is good, or restores it. The node has checked the
    /// data, and it has as many bytes as the catalog says.
    pub(crate) async fn chunk_fetch(&self, chunk: &ouroblob_catalog::Chunk) -> Result<Bytes, Error> {
        let mut last = Error::NoCopy;
        for offset in &chunk.offsets {
            self.rate.take(chunk.length).await;
            match self.copy_fetch(*offset, chunk.length).await {
                Ok(data) => return Ok(data),
                Err(error) => {
                    tracing::debug!(%offset, %error, "can't read a copy");
                    last = error;
                }
            }
        }
        for offset in &chunk.offsets {
            match self.copy_restore(*offset, chunk.length).await {
                Ok(Some(data)) => return Ok(data),
                Ok(None) => {}
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    /// Restores a chunk from the other volumes of its group, if it is in one.
    async fn copy_restore(&self, offset: Offset, length: u64) -> Result<Option<Bytes>, Error> {
        let group = self.catalog.group_find(offset.shelf, offset.volume, Read::Fresh).await?;
        let Some(group) = group else { return Ok(None) };
        let Some(number) = group.number_of(offset.shelf, offset.volume) else { return Ok(None) };
        let Some(volume) = group.data.get(number) else { return Ok(None) };
        // Nobody knows how long the owner is that comes after the data
        let end = volume.length.min(offset.position.saturating_add(Chunk::max_size(length)));
        let mut without = None;
        loop {
            let bytes = self.range_restore(&group, number, without, offset.position..end).await?;
            match Chunk::parse(offset, &bytes.into()) {
                Ok(chunk) => return Ok(chunk.data.filter(|data| data.len() as u64 == length)),
                Err(error) => {
                    without = next_without(&group, number, without);
                    if without.is_none() {
                        return Err(Error::Damaged { volume: offset.into(), reason: error.to_string() });
                    }
                }
            }
        }
    }

    async fn copy_fetch(&self, offset: Offset, expected: u64) -> Result<Bytes, Error> {
        let data = self.nodes.chunk_read(offset).await?;
        let found = data.len() as u64;
        if found == expected { Ok(data) } else { Err(Error::WrongLength { offset, expected, found }) }
    }
}
