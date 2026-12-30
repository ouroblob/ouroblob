//! How a chunk is restored from the others of its group.

use std::ops::Range;

use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_group::Scheme;
use ouroblob_group::VolumeSource;
use ouroblob_group::restore;
use ouroblob_meta::Cluster;
use ouroblob_shelf::Chunk;
use ouroblob_shelf::ChunkPieces;
use ouroblob_types::Offset;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;

/// How much of a volume is restored at once.
pub(crate) const PIECE: u64 = 1 << 20;

/// How bytes of a volume are found that is lost, or damaged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Way {
    /// As they are in the volume itself, if that is still there.
    Direct,
    /// From any others of its group.
    Others,
    /// From the others but this one, which may be damaged.
    Without(usize),
}

impl Way {
    /// Returns the next way to try if what was found on this one is wrong. The CRCs of a
    /// chunk tell that, but not which volume is damaged.
    pub(crate) fn next(self, group: &GroupRecord, lost: usize) -> Option<Self> {
        let first = match self {
            Self::Direct => return Some(Self::Others),
            Self::Others => 0,
            Self::Without(last) => last + 1,
        };
        let volumes = group.data.len() + group.parity.len();
        (first..volumes).find(|volume| *volume != lost).map(Self::Without)
    }
}

/// Reads the volumes of a group.
struct GroupVolumes<'a, N> {
    nodes: &'a N,
    group: &'a GroupRecord,
    /// One that isn't trusted.
    without: Option<usize>,
}

impl<N: Nodes> VolumeSource for GroupVolumes<'_, N> {
    type Error = Error;

    async fn read(&self, volume: usize, range: Range<u64>) -> Result<Bytes, Error> {
        let trusted = Some(volume).filter(|volume| Some(*volume) != self.without);
        let volume = trusted.and_then(|volume| self.group.volumes().nth(volume)).ok_or(Error::NoCopy)?;
        self.nodes.volume_read(VolumeKey { shelf: volume.shelf, volume: volume.volume }, range).await
    }
}

/// What could be found of a chunk.
pub(crate) struct RestoredChunk {
    pub(crate) chunk: Option<Chunk>,
    /// How much it takes in the volume, if its header was found.
    pub(crate) size: Option<u64>,
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Finds a chunk of a volume with data. It is in this range, or if that is short, only
    /// its start. Each piece of it may have to be found in another way.
    pub(crate) async fn chunk_restore(
        &self,
        group: &GroupRecord,
        number: usize,
        range: Range<u64>,
        first: Way,
    ) -> RestoredChunk {
        let volume = &group.data[number];
        let offset = Offset { shelf: volume.shelf, volume: volume.volume, position: range.start };
        let mut pieces = ChunkPieces::new(offset);
        let mut next = range.start..range.end.min(volume.length);
        loop {
            let mut way = Some(first);
            while let Some(this) = way {
                // One that takes too many volumes doesn't work, but others may
                if let Ok(bytes) = self.range_restore(group, number, this, next.clone()).await {
                    pieces.offer(next.start, &bytes);
                    if pieces.missing().is_none_or(|missing| missing != next) {
                        break;
                    }
                }
                way = this.next(group, number);
            }
            let size = pieces.size();
            match pieces.missing() {
                None => return RestoredChunk { chunk: pieces.finish(), size },
                Some(missing) if way.is_none() && missing == next => {
                    return RestoredChunk { chunk: None, size };
                }
                Some(missing) => next = missing,
            }
        }
    }

    /// Reads or restores some bytes of a volume with data.
    pub(crate) async fn range_restore(
        &self,
        group: &GroupRecord,
        number: usize,
        way: Way,
        range: Range<u64>,
    ) -> Result<Bytes, Error> {
        let without = match way {
            Way::Direct => {
                self.rate.take(range.end - range.start).await;
                let volume = group.data[number];
                let volume = VolumeKey { shelf: volume.shelf, volume: volume.volume };
                return self.nodes.volume_read(volume, range).await;
            }
            Way::Others => None,
            Way::Without(volume) => Some(volume),
        };
        let scheme = Scheme::new(group.data.len(), group.parity.len())?;
        self.rate.take((range.end - range.start) * group.data.len() as u64).await;
        let volumes = GroupVolumes { nodes: &self.nodes, group, without };
        let error = match restore(&volumes, scheme, number, range.clone()).await {
            Ok(bytes) => return Ok(bytes.into()),
            Err(error) => error,
        };
        if group.volumes().all(|volume| self.nodes.can_read(volume.shelf)) {
            return Err(error.into());
        }
        // Some have failed a moment ago, but without them it can't be done
        let volumes = GroupVolumes { nodes: &self.nodes.patient(), group, without };
        Ok(restore(&volumes, scheme, number, range).await?.into())
    }
}
