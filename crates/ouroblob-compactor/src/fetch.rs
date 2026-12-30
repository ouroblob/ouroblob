use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_meta::Cluster;
use ouroblob_types::Offset;

use crate::Compactor;
use crate::Error;
use crate::Nodes;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Reads a chunk from the first of its copies that is good. The node has checked the
    /// data, and it has as many bytes as the catalog says.
    pub(crate) async fn chunk_fetch(&self, chunk: &Chunk) -> Result<Bytes, Error> {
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
        Err(last)
    }

    async fn copy_fetch(&self, offset: Offset, expected: u64) -> Result<Bytes, Error> {
        let data = self.nodes.chunk_read(offset).await?;
        let found = data.len() as u64;
        if found == expected { Ok(data) } else { Err(Error::WrongLength { offset, expected, found }) }
    }
}
