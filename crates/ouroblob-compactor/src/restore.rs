//! How a chunk or a volume is restored from the others of its group.

use std::ops::Range;

use bytes::Bytes;
use futures_util::future::join_all;
use futures_util::stream;
use futures_util::stream::Stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_group::Scheme;
use ouroblob_group::VolumeSource;
use ouroblob_group::restore;
use ouroblob_meta::Cluster;
use ouroblob_shelf::Chunk;
use ouroblob_shelf::ChunkPieces;
use ouroblob_shelf::VolumeParser;
use ouroblob_types::Offset;

use crate::Compactor;
use crate::Error;
use crate::ListedChunk;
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
                let volume = group.data[number];
                self.nodes.take(volume.shelf, range.end - range.start).await;
                let volume = VolumeKey { shelf: volume.shelf, volume: volume.volume };
                return self.nodes.volume_read(volume, range).await;
            }
            Way::Others => None,
            Way::Without(volume) => Some(volume),
        };
        let scheme = Scheme::new(group.data.len(), group.parity.len())?;
        // Those that are asked if none fails
        let asked = group.volumes().enumerate().filter(|(other, volume)| {
            *other != number && Some(*other) != without && self.nodes.can_read(volume.shelf)
        });
        let asked = asked.take(scheme.data());
        join_all(asked.map(|(_, volume)| self.nodes.take(volume.shelf, range.end - range.start))).await;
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

/// Batches of chunks start at multiples of this.
const PAGE: usize = 4096;

/// Goes through a volume with data that is restored piece by piece.
struct Restoration<'a, C, M, N> {
    compactor: &'a Compactor<C, M, N>,
    group: &'a GroupRecord,
    number: usize,
    /// The way that is taken where there is no trouble.
    way: Way,
    parser: VolumeParser,
    /// Up to where the parser has got the bytes.
    restored: u64,
    /// Whether even the end can't be restored.
    is_over: bool,
}

impl<C: Catalog, M: Cluster, N: Nodes> Restoration<'_, C, M, N> {
    /// Returns the next chunk, or nothing after the last one. After [`Error::Damaged`] or
    /// [`Error::Unknown`] it goes on after what nobody can restore. Another error is the end.
    async fn next(&mut self) -> Result<Option<Chunk>, Error> {
        let lost = self.group.data[self.number];
        let error = loop {
            match self.parser.next_chunk() {
                Ok(Some(chunk)) => return Ok(Some(chunk)),
                Ok(None) if self.parser.is_done() || self.is_over => return Ok(None),
                Ok(None) => {
                    // The next piece
                    let range = self.restored..lost.length.min(self.restored + PIECE);
                    let end = range.end;
                    match self.compactor.range_restore(self.group, self.number, self.way, range).await {
                        Ok(bytes) => {
                            self.parser.push(&bytes);
                            self.restored = end;
                        }
                        Err(error) if self.way == Way::Direct => {
                            // The volume itself can't be read any more, but the others may
                            tracing::debug!(%error, "go on with the other volumes of the group");
                            self.way = Way::Others;
                        }
                        Err(error) => return Err(error),
                    }
                }
                Err(error) => break error,
            }
        };

        // Looks at what is at the position in all ways, and goes on after it
        let position = self.parser.position();
        let offset = Offset { shelf: lost.shelf, volume: lost.volume, position };
        let damaged = Error::of_bytes(offset.into(), &error);
        if position >= self.parser.end() {
            // Only the footer, which says that these were all
            self.is_over = true;
            self.resume_at(position);
            return Err(damaged);
        }
        if position == 0 {
            // The header of the volume says nothing that isn't known, and the chunks follow
            self.resume_at(PAGE as u64);
            return Err(damaged);
        }
        let end = position + Chunk::max_size(0);
        let restored = self.compactor.chunk_restore(self.group, self.number, position..end, self.way).await;
        if let Some(size) = restored.size {
            self.resume_at(position + size);
            return restored.chunk.ok_or(damaged).map(Some);
        }

        // Nobody knows how long it is, so it goes on with the next batch, or with the footer
        let mut start = (position + 1).next_multiple_of(PAGE as u64);
        let mut batch = None;
        while batch.is_none() && start < self.parser.end() {
            let end = self.parser.end().min(start + PIECE);
            let mut way = Some(self.way);
            while let Some(this) = way {
                let window = start..batch.unwrap_or(end);
                let bytes = self.compactor.range_restore(self.group, self.number, this, window.clone()).await;
                let bytes = bytes.unwrap_or_default();
                let mut pages = window.step_by(PAGE).zip(bytes.chunks(PAGE));
                let found = pages.find(|(at, page)| self.parser.is_batch(*at, page));
                batch = found.map(|(at, _)| at).or(batch);
                way = this.next(self.group, self.number);
            }
            start = end;
        }
        self.resume_at(batch.unwrap_or(self.parser.end()));
        restored.chunk.ok_or(damaged).map(Some)
    }

    fn resume_at(&mut self, position: u64) {
        self.parser.resume_at(position);
        self.restored = position;
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Reads or restores a volume with data, and returns its chunks. If there is no error,
    /// these were all.
    pub(crate) fn chunks_restore<'a>(
        &'a self,
        group: &'a GroupRecord,
        number: usize,
        first: Way,
    ) -> impl Stream<Item = Result<(ListedChunk, Bytes), Error>> + 'a {
        let lost = group.data[number];
        let parser = VolumeParser::new(lost.shelf, lost.volume, lost.length);
        let start =
            Restoration { compactor: self, group, number, way: first, parser, restored: 0, is_over: false };
        stream::unfold(Some(start), |restoration| async move {
            let mut restoration = restoration?;
            match restoration.next().await {
                Ok(Some(Chunk { offset, len: length, owner, data, .. })) => {
                    let listed = ListedChunk { offset, length, owner };
                    Some((Ok((listed, data.unwrap_or_default())), Some(restoration)))
                }
                Ok(None) => None,
                Err(error @ (Error::Damaged { .. } | Error::Unknown { .. })) => {
                    Some((Err(error), Some(restoration)))
                }
                Err(error) => Some((Err(error), None)),
            }
        })
    }
}
