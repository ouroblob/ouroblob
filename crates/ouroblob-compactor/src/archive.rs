//! How old data moves into an archive, and how its space there is freed.
//!
//! An archive is a bucket of an S3 server, which has whole volumes. What is there counts as safe:
//! nobody makes copies of it. So a record gets a place there only once the whole chunk was read
//! back from it, and the copies on the nodes go away like all that is not used any more.

use ouroblob_catalog::Chunk;

use crate::Compactor;

impl<C, M, N> Compactor<C, M, N> {
    /// Whether a chunk is in an archive.
    pub(crate) fn is_archived(&self, chunk: &Chunk) -> bool {
        chunk.offsets.iter().any(|offset| self.shelves.is_archive(offset.shelf))
    }
}
