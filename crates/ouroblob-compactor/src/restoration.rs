//! How a lost volume of a group is gone through.

use bytes::Bytes;
use futures_util::stream;
use futures_util::stream::Stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_meta::Cluster;
use ouroblob_shelf::VolumeParser;

use crate::Compactor;
use crate::Error;
use crate::ListedChunk;
use crate::Nodes;
use crate::VolumeKey;
use crate::restored::PIECE;
use crate::restored::Way;

/// How far a volume is restored.
struct Progress {
    parser: VolumeParser,
    position: u64,
    without: Option<usize>,
}

/// Returns which volume of a group to leave out in the next try, if what was restored
/// without this one is wrong: one of the others must be damaged, and nobody knows which.
fn next_without(group: &GroupRecord, lost: usize, without: Option<usize>) -> Option<usize> {
    let volumes = group.data.len() + group.parity.len();
    (without.map_or(0, |last| last + 1)..volumes).find(|volume| *volume != lost)
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Restores a volume with data piece by piece, and returns its chunks. If it ends
    /// without an error, these were all. Some may come more than once.
    pub(crate) fn chunks_restore<'a>(
        &'a self,
        group: &'a GroupRecord,
        number: usize,
    ) -> impl Stream<Item = Result<(ListedChunk, Bytes), Error>> + 'a {
        let lost = group.data[number];
        let volume = VolumeKey { shelf: lost.shelf, volume: lost.volume };
        let start = move |without| {
            let parser = VolumeParser::new(lost.shelf, lost.volume, lost.length);
            Progress { parser, position: 0, without }
        };
        let damaged = move |reason: String| Error::Damaged { volume, reason };
        stream::try_unfold(start(None), move |mut progress| async move {
            loop {
                match progress.parser.next_chunk() {
                    Ok(Some(chunk)) => {
                        let ouroblob_shelf::Chunk { offset, len: length, owner, data, .. } = chunk;
                        let listed = ListedChunk { offset, length, owner };
                        return Ok(Some(((listed, data.unwrap_or_default()), progress)));
                    }
                    Ok(None) => {}
                    Err(error) => {
                        let without = next_without(group, number, progress.without);
                        progress = start(Some(without.ok_or_else(|| damaged(error.to_string()))?));
                        continue;
                    }
                }
                if progress.parser.is_done() {
                    return Ok(None);
                }
                if progress.position == lost.length {
                    return Err(damaged("its end is missing".to_owned()));
                }
                let end = lost.length.min(progress.position + PIECE);
                let way = progress.without.map_or(Way::Others, Way::Without);
                let range = progress.position..end;
                progress.parser.push(&self.range_restore(group, number, way, range).await?);
                progress.position = end;
            }
        })
    }
}
