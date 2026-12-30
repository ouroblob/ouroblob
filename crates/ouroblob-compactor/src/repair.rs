//! How missing copies of chunks are made.

use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_meta::Cluster;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::placement::node_pick;
use crate::presence::Presence;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Makes the copies that a chunk should have and hasn't, and forgets those that are
    /// lost once there are enough others.
    pub(crate) async fn chunk_repair(
        &self,
        owner: &ChunkOwner,
        chunk: &Chunk,
        replicas: usize,
    ) -> Result<(), Error> {
        let is_lost = |offset: &Offset| self.shelves.presence(offset.shelf) == Presence::Lost;
        let (lost, mut kept): (Vec<_>, Vec<_>) = chunk.offsets.iter().partition(|offset| is_lost(offset));
        if lost.is_empty() && kept.len() >= replicas {
            return Ok(());
        }
        let started = Stopwatch::start();
        let added = self.copies_add(owner, chunk, &kept, replicas).await?;
        kept.extend(&added);
        if kept.len() < replicas {
            if added.is_empty() {
                return Ok(());
            }
            // They may come back, after all
            kept.extend(&lost);
        }
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed
        if self.catalog.chunk_replace(owner, &chunk.offsets, &kept).await? {
            self.count(|numbers| numbers.copies_made += added.len() as u64);
        }
        Ok(())
    }

    /// Returns how many copies of a chunk are on shelves that aren't lost.
    pub(crate) fn copies_left(&self, chunk: &Chunk) -> usize {
        let is_lost = |offset: &&Offset| self.shelves.presence(offset.shelf) == Presence::Lost;
        chunk.offsets.iter().filter(|offset| !is_lost(offset)).count()
    }

    /// Writes more copies of a chunk next to those that are `kept`, as far as there are
    /// nodes for them, and returns where they are.
    async fn copies_add(
        &self,
        owner: &ChunkOwner,
        chunk: &Chunk,
        kept: &[Offset],
        replicas: usize,
    ) -> Result<Vec<Offset>, Error> {
        let view = self.view();
        let mut used: Vec<NodeId> =
            kept.iter().filter_map(|offset| view.shelves.get(&offset.shelf).copied()).collect();
        let (mut added, mut data) = (Vec::new(), None);
        while kept.len() + added.len() < replicas {
            let Some(node) = node_pick(&view.nodes, &used, None, chunk.length) else { break };
            let data = match &data {
                Some(data) => Bytes::clone(data),
                None => data.insert(self.chunk_fetch(chunk).await?).clone(),
            };
            let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
            // Also not where one is that is lost, as that shelf may come back
            let others: Vec<_> = chunk.offsets.iter().chain(&added).copied().collect();
            added.push(self.copy_write(node, owner, data, &others).await?);
            used.push(node);
        }
        Ok(added)
    }

    /// Writes one more copy of a chunk to a node, and returns where it is. That must be
    /// neither a shelf nor a node that has one of the `others` now, whatever was known when
    /// the node was picked.
    pub(crate) async fn copy_write(
        &self,
        node: NodeId,
        owner: Bytes,
        data: Bytes,
        others: &[Offset],
    ) -> Result<Offset, Error> {
        let offset = self.nodes.chunk_write(node, owner, data).await?;
        for other in others {
            let owner = self.cluster.shelf_owner(other.shelf).await.map_err(Error::Cluster)?;
            if other.shelf == offset.shelf || owner == Some(node) {
                return Err(Error::SamePlace { offset });
            }
        }
        Ok(offset)
    }
}
