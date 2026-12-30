//! How the chunks of a lost volume are restored from the others of its group.

use std::ops::Range;

use bytes::Bytes;
use futures_util::stream;
use futures_util::stream::Stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_group::Scheme;
use ouroblob_group::VolumeSource;
use ouroblob_group::restore;
use ouroblob_meta::Cluster;
use ouroblob_shelf::VolumeParser;

use crate::Compactor;
use crate::Error;
use crate::ListedChunk;
use crate::Nodes;
use crate::VolumeKey;

/// How much of a volume is restored at once.
pub(crate) const PIECE: u64 = 1 << 20;

/// Reads the volumes of a group.
struct GroupVolumes<'a, N> {
    nodes: &'a N,
    group: &'a GroupRecord,
}

impl<N: Nodes> VolumeSource for GroupVolumes<'_, N> {
    type Error = Error;

    async fn read(&self, volume: usize, range: Range<u64>) -> Result<Bytes, Error> {
        let volume = self.group.volumes().nth(volume).ok_or(Error::NoCopy)?;
        self.nodes.volume_read(VolumeKey { shelf: volume.shelf, volume: volume.volume }, range).await
    }
}

/// How far a volume is restored.
struct Progress {
    parser: VolumeParser,
    position: u64,
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Restores a volume with data piece by piece, and returns its chunks. If it ends
    /// without an error, these were all.
    pub(crate) fn chunks_restore<'a>(
        &'a self,
        group: &'a GroupRecord,
        number: usize,
    ) -> impl Stream<Item = Result<(ListedChunk, Bytes), Error>> + 'a {
        let lost = group.data[number];
        let volume = VolumeKey { shelf: lost.shelf, volume: lost.volume };
        let parser = VolumeParser::new(lost.shelf, lost.volume, lost.length);
        let damaged = move |reason: String| Error::Damaged { volume, reason };
        stream::try_unfold(Progress { parser, position: 0 }, move |mut progress| async move {
            loop {
                if let Some(chunk) =
                    progress.parser.next_chunk().map_err(|error| damaged(error.to_string()))?
                {
                    let listed = ListedChunk { offset: chunk.offset, length: chunk.len, owner: chunk.owner };
                    return Ok(Some(((listed, chunk.data.unwrap_or_default()), progress)));
                }
                if progress.parser.is_done() {
                    return Ok(None);
                }
                if progress.position == lost.length {
                    return Err(damaged("its end is missing".to_owned()));
                }
                let end = lost.length.min(progress.position + PIECE);
                progress.parser.push(&self.range_restore(group, number, progress.position..end).await?);
                progress.position = end;
            }
        })
    }

    async fn range_restore(
        &self,
        group: &GroupRecord,
        number: usize,
        range: Range<u64>,
    ) -> Result<Vec<u8>, Error> {
        let scheme = Scheme::new(group.data.len(), group.parity.len())?;
        self.rate.take((range.end - range.start) * group.data.len() as u64).await;
        Ok(restore(&GroupVolumes { nodes: &self.nodes, group }, scheme, number, range).await?)
    }
}
