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
use crate::VolumeKey;
use crate::known::Known;
use crate::placement::node_pick;
use crate::presence::Presence;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Makes the copies that a chunk should have and hasn't, and forgets those that are lost
    /// or in damaged volumes once there are enough others.
    pub(crate) async fn chunk_repair(
        &self,
        owner: &ChunkOwner,
        chunk: &Chunk,
        replicas: usize,
    ) -> Result<(), Error> {
        let (lost, mut kept): (Vec<Offset>, Vec<_>) =
            chunk.offsets.iter().partition(|offset| !self.is_good(offset));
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
            let is_new_shelf = |lost: &&Offset| added.iter().all(|new| new.shelf != lost.shelf);
            kept.extend(lost.iter().filter(is_new_shelf));
        }
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed
        if self.catalog.chunk_replace(owner, &chunk.offsets, &kept).await? {
            self.count(|numbers| numbers.copies_made += added.len() as u64);
        }
        Ok(())
    }

    /// Returns how many good copies a chunk has.
    pub(crate) fn copies_left(&self, chunk: &Chunk) -> usize {
        chunk.offsets.iter().filter(|offset| self.is_good(offset)).count()
    }

    /// Whether a copy is on a shelf that isn't lost, and in a volume that isn't damaged.
    fn is_good(&self, offset: &Offset) -> bool {
        self.shelves.presence(offset.shelf) != Presence::Lost && !self.is_in_damaged(offset)
    }

    /// Whether a copy is in a volume that has some damage. The copy itself may be fine.
    fn is_in_damaged(&self, offset: &Offset) -> bool {
        matches!(self.known.get(VolumeKey::from(*offset)), Some(Known::Damaged { .. }))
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
            let others = chunk.offsets.iter().filter(|offset| !self.is_in_damaged(offset));
            let others: Vec<_> = others.chain(&added).copied().collect();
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
