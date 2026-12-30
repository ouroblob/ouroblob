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
use crate::cluster_view::ClusterView;
use crate::placement::node_pick;
use crate::presence::Presence;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Makes the copies that a chunk should have and hasn't, and forgets those that are
    /// lost once there are enough others.
    pub(crate) async fn chunk_repair(
        &self,
        view: &ClusterView,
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
        let added = self.copies_add(view, owner, chunk, &kept, replicas).await?;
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

    /// Writes more copies of a chunk next to those that are `kept`, as far as there are
    /// nodes for them, and returns where they are.
    async fn copies_add(
        &self,
        view: &ClusterView,
        owner: &ChunkOwner,
        chunk: &Chunk,
        kept: &[Offset],
        replicas: usize,
    ) -> Result<Vec<Offset>, Error> {
        let mut used: Vec<NodeId> =
            kept.iter().filter_map(|offset| view.shelves.get(&offset.shelf).copied()).collect();
        let (mut added, mut data) = (Vec::new(), None);
        while kept.len() + added.len() < replicas {
            let Some(node) = node_pick(&view.nodes, &used, None) else { break };
            let data = match &data {
                Some(data) => Bytes::clone(data),
                None => data.insert(self.chunk_fetch(chunk).await?).clone(),
            };
            let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
            added.push(self.nodes.chunk_write(node, owner, data).await?);
            used.push(node);
        }
        Ok(added)
    }
}
