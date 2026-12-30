//! How missing copies of chunks are made.

use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_meta::Cluster;
use ouroblob_meta::Node;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::again::again;
use crate::health::Purpose;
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
        if again(async || self.catalog.chunk_replace(owner, &chunk.offsets, &kept).await).await? {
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
        let used = self.nodes_of(kept);
        let missing = replicas - kept.len().min(replicas);
        if missing == 0 || node_pick(&self.good_nodes(), &used, None, chunk.length).is_none() {
            return Ok(Vec::new());
        }
        let data = self.chunk_fetch(chunk).await?;
        let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
        // Also not where one is that is lost, as that shelf may come back
        let others = chunk.offsets.iter().copied().filter(|offset| !self.is_in_damaged(offset));
        Ok(self.copies_write((owner, data), missing, (used, None), others.collect()).await)
    }

    /// Returns the nodes that have these copies.
    pub(crate) fn nodes_of(&self, offsets: &[Offset]) -> Vec<NodeId> {
        let view = self.view();
        offsets.iter().filter_map(|offset| view.shelves.get(&offset.shelf).copied()).collect()
    }

    /// Returns the nodes that can be expected to take new data.
    pub(crate) fn good_nodes(&self) -> Vec<Node> {
        let is_good = |node: &&Node| {
            self.nodes.is_good(node.id, Purpose::Write) && self.nodes.is_good(node.id, Purpose::Read)
        };
        self.view().nodes.iter().filter(is_good).cloned().collect()
    }

    /// Writes up to `count` copies of a chunk, with its owner, each to another node but those
    /// that are `used`, and returns where they are. It takes the node `first` if it can, and
    /// goes on with the next one if one fails. None comes to a shelf or node that has one of
    /// the `others`.
    pub(crate) async fn copies_write(
        &self,
        (owner, data): (Bytes, Bytes),
        count: usize,
        (mut used, first): (Vec<NodeId>, Option<NodeId>),
        mut others: Vec<Offset>,
    ) -> Vec<Offset> {
        let (mut added, mut failed) = (Vec::new(), Vec::new());
        while added.len() < count {
            let mut nodes = self.good_nodes();
            nodes.retain(|node| !failed.contains(&node.id));
            let Some(node) = node_pick(&nodes, &used, first, data.len() as u64) else { break };
            match self.copy_write(node, owner.clone(), data.clone(), &others).await {
                Ok(offset) => {
                    added.push(offset);
                    others.push(offset);
                    used.push(node);
                }
                Err(error) => {
                    self.note_problem();
                    tracing::warn!(%node, %error, "can't write a copy to a node");
                    failed.push(node);
                }
            }
        }
        added
    }

    /// Writes one more copy of a chunk to a node, and returns where it is. That must be
    /// neither a shelf nor a node that has one of the `others` now, whatever was known when
    /// the node was picked.
    async fn copy_write(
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
