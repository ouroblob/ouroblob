//! How a volume of a group is gone through that is lost, or damaged.

use bytes::Bytes;
use futures_util::stream;
use futures_util::stream::Stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_meta::Cluster;
use ouroblob_shelf::Chunk;
use ouroblob_shelf::VolumeParser;
use ouroblob_types::Offset;

use crate::Compactor;
use crate::Error;
use crate::ListedChunk;
use crate::Nodes;
use crate::restored::PIECE;
use crate::restored::Way;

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

impl<'a, C: Catalog, M: Cluster, N: Nodes> Restoration<'a, C, M, N> {
    fn new(compactor: &'a Compactor<C, M, N>, group: &'a GroupRecord, number: usize, way: Way) -> Self {
        let lost = group.data[number];
        let parser = VolumeParser::new(lost.shelf, lost.volume, lost.length);
        Self { compactor, group, number, way, parser, restored: 0, is_over: false }
    }

    /// Returns the next chunk, or nothing after the last one. After [`Error::Damaged`] it
    /// goes on after what nobody can restore. Another error is the end.
    async fn next(&mut self) -> Result<Option<Chunk>, Error> {
        loop {
            match self.parser.next_chunk() {
                Ok(Some(chunk)) => return Ok(Some(chunk)),
                Ok(None) if self.parser.is_done() || self.is_over => return Ok(None),
                Ok(None) => match self.restore_piece().await {
                    Ok(()) => {}
                    Err(Error::Damaged { reason, .. }) if self.way == Way::Direct => {
                        // The volume itself can't be read any more, but the others may
                        tracing::debug!(reason, "go on with the other volumes of the group");
                        self.way = Way::Others;
                    }
                    Err(error) => return Err(error),
                },
                Err(error) => return self.next_in_trouble(&error).await.map(Some),
            }
        }
    }

    /// Looks at what is at the position in all ways, and goes on after it.
    async fn next_in_trouble(&mut self, error: &ouroblob_shelf::Error) -> Result<Chunk, Error> {
        let lost = &self.group.data[self.number];
        let position = self.parser.position();
        let offset = Offset { shelf: lost.shelf, volume: lost.volume, position };
        let damaged = Error::Damaged { volume: offset.into(), reason: error.to_string() };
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
        match restored.size {
            Some(size) => self.resume_at(position + size),
            None => self.skip_batch(position).await,
        }
        restored.chunk.ok_or(damaged)
    }

    async fn restore_piece(&mut self) -> Result<(), Error> {
        let length = self.group.data[self.number].length;
        let end = length.min(self.restored + PIECE);
        let range = self.restored..end;
        let bytes = self.compactor.range_restore(self.group, self.number, self.way, range).await?;
        self.parser.push(&bytes);
        self.restored = end;
        Ok(())
    }

    fn resume_at(&mut self, position: u64) {
        self.parser.resume_at(position);
        self.restored = position;
    }

    /// Goes on with the next batch after a position, or with the footer.
    async fn skip_batch(&mut self, position: u64) {
        let mut start = (position + 1).next_multiple_of(PAGE as u64);
        while start < self.parser.end() {
            let end = self.parser.end().min(start + PIECE);
            let (mut way, mut first) = (Some(self.way), None);
            while let Some(this) = way {
                let window = start..first.unwrap_or(end);
                let bytes = self.compactor.range_restore(self.group, self.number, this, window.clone()).await;
                let bytes = bytes.unwrap_or_default();
                let mut pages = window.step_by(PAGE).zip(bytes.chunks(PAGE));
                let batch = pages.find(|(at, page)| self.parser.is_batch(*at, page));
                first = batch.map(|(at, _)| at).or(first);
                way = this.next(self.group, self.number);
            }
            if let Some(batch) = first {
                return self.resume_at(batch);
            }
            start = end;
        }
        self.resume_at(self.parser.end());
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
        let start = Some(Restoration::new(self, group, number, first));
        stream::unfold(start, |restoration| async move {
            let mut restoration = restoration?;
            match restoration.next().await {
                Ok(Some(Chunk { offset, len: length, owner, data, .. })) => {
                    let listed = ListedChunk { offset, length, owner };
                    Some((Ok((listed, data.unwrap_or_default())), Some(restoration)))
                }
                Ok(None) => None,
                Err(error @ Error::Damaged { .. }) => Some((Err(error), Some(restoration))),
                Err(error) => Some((Err(error), None)),
            }
        })
    }
}
