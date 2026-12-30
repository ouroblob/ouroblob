//! Where the data of new groups comes from.

use std::cell::RefCell;
use std::collections::HashSet;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream::LocalBoxStream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_meta::Cluster;
use ouroblob_types::Offset;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::fetch::check_data;
use crate::restored::Way;
use crate::volume_chunks::UsedChunk;
use crate::volume_chunks::look_up;
use crate::volume_chunks::used_chunks;

/// How many chunks are read at the same time.
const READS: usize = 8;

/// A volume whose used chunks go into a new group.
#[derive(Clone, Debug)]
pub(crate) struct Source {
    pub(crate) volume: VolumeKey,
    /// About how much data it gives.
    pub(crate) bytes: u64,
    /// Whether it must not wait until there is enough data for a full group.
    pub(crate) is_urgent: bool,
    /// How its bytes are found if it is lost or damaged.
    pub(crate) restored: Option<Restored>,
}

/// A volume of a group that nobody can go through as usual.
#[derive(Clone, Debug)]
pub(crate) struct Restored {
    pub(crate) group: GroupRecord,
    /// The number of the volume in the group.
    pub(crate) number: usize,
    /// The way to try first.
    pub(crate) way: Way,
}

/// The copies of the chunks that a new group has already.
pub(crate) type Taken = RefCell<HashSet<Offset>>;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Reads the used chunks of a volume, each from any copy that is good, but for those
    /// that are `taken`, and takes them. It goes on after an error that is only about one
    /// chunk.
    pub(crate) fn source_chunks<'a>(
        &'a self,
        source: &'a Source,
        taken: &'a Taken,
    ) -> LocalBoxStream<'a, Result<(UsedChunk, Bytes), Error>> {
        let Some(Restored { group, number, way }) = &source.restored else {
            let chunks = used_chunks(&self.catalog, &self.nodes, &self.rate, source.volume);
            let new = chunks.filter_map(async |used| used.map(|used| take(taken, used)).transpose());
            let read = move |used: Result<UsedChunk, Error>| async move {
                let used = used?;
                let data = self.chunk_fetch(&used.chunk).await?;
                Ok((used, data))
            };
            return new.map(read).buffered(READS).boxed_local();
        };
        let look = move |restored: Result<_, Error>| async move {
            let (listed, data) = restored?;
            let Some(used) = look_up(&self.catalog, source.volume, listed).await? else { return Ok(None) };
            let data = match check_data(&used.chunk, used.listed.offset, data) {
                Ok(data) => data,
                // Another copy may be the right one
                Err(_) => self.chunk_fetch(&used.chunk).await?,
            };
            Ok(Some((used, data)))
        };
        let used = self.chunks_restore(group, *number, *way).map(look).buffered(READS);
        let new = used.filter_map(async |used| {
            used.map(|used| used.and_then(|(used, data)| Some((take(taken, used)?, data)))).transpose()
        });
        new.boxed_local()
    }
}

/// Takes a chunk with all its copies, unless it is taken already.
fn take(taken: &Taken, used: UsedChunk) -> Option<UsedChunk> {
    let mut taken = taken.borrow_mut();
    let is_new = !taken.contains(&used.listed.offset);
    taken.extend(&used.chunk.offsets);
    is_new.then_some(used)
}
