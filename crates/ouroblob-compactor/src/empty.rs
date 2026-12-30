//! How the used chunks are moved out of a volume.

use std::pin::pin;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::cluster_view::ClusterView;
use crate::placement::node_pick;
use crate::volume_chunks::UsedChunk;
use crate::volume_chunks::used_chunks;

/// How many chunks are moved at the same time.
const MOVES: usize = 8;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Moves the used chunks of a volume to others. If it stops early, those that were
    /// moved aren't used in this one any more.
    pub(crate) async fn volume_empty(&self, view: &ClusterView, volume: &VolumeInfo) -> Result<(), Error> {
        let chunks = used_chunks(&self.catalog, &self.nodes, &self.rate, volume.key);
        let moves = chunks.map(move |used| async move { self.chunk_move(view, used?).await });
        pin!(moves.buffer_unordered(MOVES)).try_collect().await
    }

    /// Writes one more copy of a chunk, and puts it in the place of the one in the
    /// volume that is emptied.
    async fn chunk_move(&self, view: &ClusterView, used: UsedChunk) -> Result<(), Error> {
        let UsedChunk { listed, owner, chunk } = used;
        let from = listed.offset;
        let others: Vec<_> = chunk.offsets.iter().copied().filter(|offset| *offset != from).collect();
        let used: Vec<_> =
            others.iter().filter_map(|offset| view.shelves.get(&offset.shelf).copied()).collect();
        let here = view.shelves.get(&from.shelf).copied();
        let node = node_pick(&view.nodes, &used, here).ok_or(Error::NoRoom)?;

        let data = self.chunk_fetch(&chunk).await?;
        let started = Stopwatch::start();
        let to = self.copy_write(node, listed.owner, data, &others).await?;
        let moved: Vec<Offset> =
            chunk.offsets.iter().map(|offset| if *offset == from { to } else { *offset }).collect();
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed: the next look finds out
        if self.catalog.chunk_replace(&owner, &chunk.offsets, &moved).await? {
            self.count(|numbers| numbers.bytes_moved += chunk.length);
        }
        Ok(())
    }

    /// Checks that what was written since `started` is so new that nobody will delete it
    /// before the catalog lists it.
    pub(crate) fn check_is_new(&self, started: Stopwatch) -> Result<(), Error> {
        if started.elapsed() < self.options.max_write_time { Ok(()) } else { Err(Error::TooSlow) }
    }
}
