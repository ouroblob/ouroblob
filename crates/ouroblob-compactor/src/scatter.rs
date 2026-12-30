//! How the chunks of a group become ordinary copies again, if there can't be another group.

use std::collections::VecDeque;
use std::pin::pin;

use bytes::Bytes;
use futures_util::StreamExt;
use ouroblob_catalog::Catalog;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::group_make::Moves;
use crate::group_source::Source;
use crate::group_source::Taken;
use crate::placement::node_pick;
use crate::volume_chunks::UsedChunk;

/// How many chunks are written at the same time.
const WRITES: usize = 8;

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Writes what is used of groups as copies, one volume after the other.
    pub(crate) async fn groups_scatter(&self, sources: VecDeque<Source>) -> Result<(), Error> {
        for source in sources {
            self.step().await;
            self.sources_scatter(&mut [source].into()).await?;
        }
        Ok(())
    }

    /// Writes the used chunks of these volumes as copies. Returns whether these were all.
    pub(crate) async fn sources_scatter(&self, sources: &mut VecDeque<Source>) -> Result<bool, Error> {
        let replicas = self.cluster.config_get(BUCKET_REPLICAS).await.map_err(Error::Cluster)?;
        let replicas = replicas.get() as usize;
        let mut are_whole = true;
        while let Some(source) = sources.pop_front() {
            let taken = Taken::default();
            let copies = self.source_chunks(&source, &taken).map(|chunk| async move {
                let (used, data) = chunk?;
                self.chunk_scatter(used, data, replicas).await
            });
            let mut copies = pin!(copies.buffer_unordered(WRITES));
            let mut moves = Moves::default();
            while let Some(result) = copies.next().await {
                if let Err(error) = result {
                    self.note_unmoved(source.volume, &error, &mut moves);
                }
            }
            self.source_done(source.volume, moves).await;
            are_whole &= moves.is_whole;
        }
        Ok(are_whole)
    }

    async fn chunk_scatter(&self, used: UsedChunk, data: Bytes, replicas: usize) -> Result<(), Error> {
        let UsedChunk { listed, owner, chunk } = used;
        let view = self.view();
        let started = Stopwatch::start();
        let (mut nodes, mut offsets) = (Vec::new(), Vec::new());
        while offsets.len() < replicas
            && let Some(node) = node_pick(&view.nodes, &nodes, None, chunk.length)
        {
            let offset = self.copy_write(node, listed.owner.clone(), data.clone(), &offsets).await?;
            offsets.push(offset);
            nodes.push(node);
        }
        // One alone would be worse than what is left of the group
        if offsets.len() < replicas.min(2) {
            return Err(Error::NoRoom);
        }
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed
        if self.catalog.chunk_replace(&owner, &chunk.offsets, &offsets).await? {
            self.count(|numbers| numbers.copies_made += offsets.len() as u64);
        }
        Ok(())
    }
}
