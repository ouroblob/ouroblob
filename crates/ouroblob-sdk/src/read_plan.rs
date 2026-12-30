use std::collections::VecDeque;
use std::ops::Range;
use std::rc::Rc;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::Contents;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::PartRef;
use ouroblob_catalog::Read;
use ouroblob_types::Uuid;

use crate::Error;
use crate::chunk_source::ChunkSource;

/// Some bytes of a chunk.
#[derive(Debug)]
pub(crate) struct PlannedRead {
    /// The record that lists the chunk, and the place of the chunk in its list.
    pub(crate) source: Rc<ChunkSource>,
    pub(crate) index: usize,
    pub(crate) chunk: Chunk,
    pub(crate) range: Range<u64>,
}

/// What is still to be read of an object, in order.
#[derive(Debug)]
pub(crate) struct ReadPlan {
    chunks: VecDeque<PlannedRead>,
    /// The parts after them. What chunks they have is not known yet.
    parts: VecDeque<(PartRef, Range<u64>)>,
    upload: Uuid,
}

impl ReadPlan {
    /// Plans to read these bytes of an object.
    pub(crate) fn new(bucket: &str, name: &str, object: &ObjectRecord, range: Range<u64>) -> Self {
        match &object.contents {
            Contents::Chunks(chunks) => {
                let source = ChunkSource::Object { bucket: bucket.into(), name: name.into(), id: object.id };
                Self {
                    chunks: plan(source, chunks.clone(), range),
                    parts: VecDeque::new(),
                    upload: Uuid::nil(),
                }
            }
            Contents::Parts { upload, parts } => {
                let parts = cut(parts.clone(), |part| part.size, range).map(|(_, part, range)| (part, range));
                Self { chunks: VecDeque::new(), parts: parts.collect(), upload: *upload }
            }
        }
    }

    /// Returns what to read next. If the caller doesn't wait for the end of this, the
    /// next call returns the same.
    pub(crate) async fn next<C: Catalog>(&mut self, catalog: &C) -> Result<Option<PlannedRead>, Error> {
        while self.chunks.is_empty()
            && let Some((part, range)) = self.parts.front()
        {
            let source = ChunkSource::Part { upload: self.upload, part: part.clone() };
            let chunks = source.chunks(catalog, Read::Cached).await?.ok_or(Error::Gone)?;
            self.chunks = plan(source, chunks, range.clone());
            self.parts.pop_front();
        }
        Ok(self.chunks.pop_front())
    }
}

fn plan(source: ChunkSource, chunks: Vec<Chunk>, range: Range<u64>) -> VecDeque<PlannedRead> {
    let source = Rc::new(source);
    let reads = cut(chunks, |chunk| chunk.length, range);
    reads.map(|(index, chunk, range)| PlannedRead { source: source.clone(), index, chunk, range }).collect()
}

/// Returns the pieces that have some of the bytes in `range`, each with its place in
/// the list and which of its own bytes these are.
fn cut<T>(
    pieces: Vec<T>,
    length: impl Fn(&T) -> u64,
    range: Range<u64>,
) -> impl Iterator<Item = (usize, T, Range<u64>)> {
    let mut end = 0;
    pieces.into_iter().enumerate().filter_map(move |(index, piece)| {
        let start = end;
        end += length(&piece);
        let (first, last) = (range.start.max(start), range.end.min(end));
        (first < last).then(|| (index, piece, first - start..last - start))
    })
}
