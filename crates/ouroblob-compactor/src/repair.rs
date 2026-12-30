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
use crate::health::Purpose;
use crate::known::Known;
use crate::placement::node_pick;
use crate::presence::Presence;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Makes the copies that a chunk should have and hasn't, and forgets those that are lost
    /// or in damaged volumes once there are enough others. `written_ms` is the time of the
    /// record. Returns whether there are enough now.
    pub(crate) async fn chunk_repair(
        &self,
        owner: &ChunkOwner,
        (chunk, written_ms): (&Chunk, u64),
        replicas: usize,
    ) -> Result<bool, Error> {
        let (lost, mut kept): (Vec<Offset>, Vec<_>) =
            chunk.offsets.iter().partition(|offset| !self.is_good(offset, written_ms));
        if lost.is_empty() && kept.len() >= replicas {
            return Ok(true);
        }
        let started = Stopwatch::start();
        // Also not where one is that is lost, as that shelf may come back
        let others = chunk.offsets.iter().copied().filter(|offset| !self.is_broken(offset, written_ms));
        let added = self.copies_add(owner, chunk, (&kept, others.collect()), replicas).await?;
        kept.extend(&added);
        let is_enough = kept.len() >= replicas;
        if !is_enough {
            let is_missing = |lost: &&Offset| self.crashes.is_missing(lost);
            if kept.is_empty() || added.is_empty() && !lost.iter().any(|lost| is_missing(&lost)) {
                return Ok(false);
            }
            // They may come back, after all, but not those that a crash has taken
            let is_new_shelf = |lost: &&Offset| added.iter().all(|new| new.shelf != lost.shelf);
            kept.extend(lost.iter().filter(|lost| is_new_shelf(lost) && !is_missing(lost)));
        }
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed
        if self.again.call(async || self.catalog.chunk_replace(owner, &chunk.offsets, &kept).await).await? {
            self.count(|numbers| numbers.copies_made += added.len() as u64);
            self.crashes.forget(&lost);
        }
        Ok(is_enough)
    }

    /// Returns how many good copies a chunk has.
    pub(crate) fn copies_left(&self, chunk: &Chunk, written_ms: u64) -> usize {
        chunk.offsets.iter().filter(|offset| self.is_good(offset, written_ms)).count()
    }

    /// Whether a copy is on a shelf that isn't lost, and in a volume that isn't damaged.
    fn is_good(&self, offset: &Offset, written_ms: u64) -> bool {
        self.shelves.presence(offset.shelf) != Presence::Lost && !self.is_broken(offset, written_ms)
    }

    /// Whether a copy isn't there, or is in a volume that is gone or has some damage. The copy
    /// itself may be fine then.
    fn is_broken(&self, offset: &Offset, written_ms: u64) -> bool {
        let volume = VolumeKey::from(*offset);
        self.crashes.is_missing(offset)
            || matches!(self.known.get(volume), Some(Known::Damaged { .. }))
            || self.survey.borrow().is_gone(volume, written_ms)
    }

    /// Writes more copies of a chunk next to those that are `kept`, as far as there are
    /// nodes for them, and returns where they are. None comes to where one of the `others` is.
    async fn copies_add(
        &self,
        owner: &ChunkOwner,
        chunk: &Chunk,
        (kept, others): (&[Offset], Vec<Offset>),
        replicas: usize,
    ) -> Result<Vec<Offset>, Error> {
        let used = self.nodes_of(kept);
        let missing = replicas - kept.len().min(replicas);
        if missing == 0 || node_pick(&self.good_nodes(), &used, None, chunk.length).is_none() {
            return Ok(Vec::new());
        }
        let data = self.chunk_fetch(chunk).await?;
        let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
        Ok(self.copies_write((owner, data), missing, (used, None), others).await)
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
        self.survey.borrow_mut().note_written(offset.into());
        for other in others {
            let owner = self.cluster.shelf_owner(other.shelf).await.map_err(Error::Cluster)?;
            if other.shelf == offset.shelf || owner == Some(node) {
                return Err(Error::SamePlace { offset });
            }
        }
        Ok(offset)
    }
}
