use std::collections::VecDeque;
use std::ops::Range;
use std::rc::Rc;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::Read;

use crate::chunk_source::ChunkSource;

/// How many parts to look up at once.
const LOOKUPS: usize = 128;
/// Up to so many parts are remembered for the next reader. More of them would only push
/// out what others need.
const MAX_CACHED: usize = 100;

/// Some bytes of a chunk.
#[derive(Clone, Debug)]
pub(crate) struct PlannedRead {
    /// The record that lists the chunk, and the place of the chunk in its list.
    pub(crate) source: Rc<ChunkSource>,
    pub(crate) index: usize,
    pub(crate) chunk: Chunk,
    pub(crate) range: Range<u64>,
}

/// What is still to be read of an object, in order.
#[derive(Debug, Default)]
pub(crate) struct ReadPlan {
    chunks: VecDeque<PlannedRead>,
    /// The parts after them, with their chunks.
    parts: VecDeque<(ChunkSource, Vec<Chunk>, Range<u64>)>,
}

impl ReadPlan {
    /// Plans to read these bytes of an object, or returns nothing if some of its parts
    /// are gone, since it was replaced or deleted.
    ///
    /// It looks up all parts now. Their records are deleted with the object, but the
    /// chunks stay for a while.
    pub(crate) async fn new<C: Catalog>(
        catalog: &C,
        bucket: &str,
        name: &str,
        object: &ObjectRecord,
        range: Range<u64>,
    ) -> Result<Option<Self>, Error> {
        match &object.contents {
            Contents::Chunks(chunks) => {
                let source = ChunkSource::Object { bucket: bucket.into(), name: name.into(), id: object.id };
                Ok(Some(Self { chunks: plan(source, chunks.clone(), range), ..Self::default() }))
            }
            Contents::Parts { upload, parts } => {
                let parts: Vec<_> = cut(parts.clone(), |part| part.size, range).collect();
                let read = if parts.len() <= MAX_CACHED { Read::Cached } else { Read::Fresh };
                let find = async |(_, part, range)| {
                    let source = ChunkSource::Part { upload: *upload, part };
                    let chunks = source.chunks(catalog, read).await?;
                    Ok::<_, Error>(chunks.map(|chunks| (source, chunks, range)))
                };
                let parts: Vec<_> = stream::iter(parts).map(find).buffered(LOOKUPS).try_collect().await?;
                let parts: Option<_> = parts.into_iter().collect();
                Ok(parts.map(|parts| Self { parts, ..Self::default() }))
            }
        }
    }

    /// Returns how many bytes can be read next at once, up to `max`, or nothing at the
    /// end.
    pub(crate) fn next_length(&mut self, max: u64) -> Option<u64> {
        while self.chunks.is_empty()
            && let Some((source, chunks, range)) = self.parts.pop_front()
        {
            self.chunks = plan(source, chunks, range);
        }
        let range = &self.chunks.front()?.range;
        Some(max.min(range.end - range.start))
    }

    /// Returns what to read next, up to so many bytes.
    pub(crate) fn next(&mut self, length: u64) -> Option<PlannedRead> {
        let length = self.next_length(length)?;
        let first = self.chunks.front_mut()?;
        let end = first.range.start + length;
        if end == first.range.end {
            return self.chunks.pop_front();
        }
        let range = first.range.start..end;
        first.range.start = end;
        Some(PlannedRead { range, ..first.clone() })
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
