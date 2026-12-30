use futures_util::StreamExt;
use futures_util::stream::Stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;

use crate::Compactor;
use crate::Error;
use crate::ListedChunk;
use crate::Nodes;
use crate::VolumeKey;

/// How many chunks are looked up in the catalog at the same time.
const LOOKUPS: usize = 32;

/// How much a node reads at once while it looks for the chunks of a volume.
const READ_AHEAD: u64 = 1 << 20;

/// About what a chunk takes besides its data and its owner.
pub(crate) const OVERHEAD: u64 = 64;

/// A chunk in a volume that its owner lists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UsedChunk {
    pub(crate) listed: ListedChunk,
    pub(crate) owner: ChunkOwner,
    /// The chunk as its owner lists it, with all its copies.
    pub(crate) chunk: Chunk,
}

impl<C: Catalog, M, N: Nodes> Compactor<C, M, N> {
    /// Goes through the chunks of a volume that nobody writes to any more, and returns
    /// those that are used.
    ///
    /// If it ends without an error, all others are not used, and if they are old enough,
    /// they never will be. After an error, nobody knows: whatever can't be read or
    /// understood, or looked up, counts as used.
    pub(crate) fn used_chunks(&self, volume: VolumeKey) -> impl Stream<Item = Result<UsedChunk, Error>> {
        self.all_chunks(volume).filter_map(async |found| found.map(|(_, used)| used).transpose())
    }

    /// Like [`Self::used_chunks`], but returns something for the others, too. The number is
    /// about how much of the volume a chunk takes.
    pub(crate) fn all_chunks(
        &self,
        volume: VolumeKey,
    ) -> impl Stream<Item = Result<(u64, Option<UsedChunk>), Error>> {
        let paced = self.nodes.chunk_list(volume).then(move |listed| async move {
            if let Ok(ListedChunk { length, owner, .. }) = &listed {
                // The node leaves out most of a large one
                self.rate.take((*length).min(READ_AHEAD) + owner.len() as u64).await;
            }
            listed
        });
        let looked_up = paced.map(move |listed: Result<ListedChunk, Error>| async move {
            let listed = listed?;
            let size = listed.length + listed.owner.len() as u64 + OVERHEAD;
            Ok((size, self.look_up(volume, listed).await?))
        });
        looked_up.buffered(LOOKUPS)
    }

    /// Finds out whether a chunk that is in a volume is used.
    pub(crate) async fn look_up(
        &self,
        volume: VolumeKey,
        listed: ListedChunk,
    ) -> Result<Option<UsedChunk>, Error> {
        let owner = str::from_utf8(&listed.owner).ok().and_then(|owner| owner.parse::<ChunkOwner>().ok());
        let owner = owner.ok_or_else(|| Error::Unknown {
            volume,
            reason: format!("nobody knows whose the chunk at {} is", listed.offset),
        })?;
        let found = self.again.call(async || self.catalog.chunk_find(&owner, listed.offset).await).await?;
        Ok(found.map(|chunk| UsedChunk { listed, owner, chunk }))
    }
}
