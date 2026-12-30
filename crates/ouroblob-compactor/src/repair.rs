//! How missing copies are made, and when.

use std::collections::BTreeSet;
use std::time::Instant;

use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::Node;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;
use ouroblob_types::crc32c;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::restored::Way;
use crate::survey::Known;
use crate::view::Presence;
use crate::view::node_pick;
use crate::walk::Aim;
use crate::watched::Purpose;
use crate::watched::Watched;

/// What has lost copies, or may have.
#[derive(Clone, Debug, Default)]
struct Losses {
    shelves: BTreeSet<ShelfId>,
    /// The volumes that a crash has left.
    abandoned: BTreeSet<VolumeKey>,
}

impl Losses {
    fn are_in(&self, others: &Self) -> bool {
        self.shelves.is_subset(&others.shelves) && self.abandoned.is_subset(&others.abandoned)
    }
}

/// When everything was looked at the last time.
#[derive(Debug)]
pub(crate) struct Mended {
    at: Instant,
    /// What was lost then.
    losses: Losses,
    /// Those after which all was saved that one more could have destroyed.
    saved: Losses,
    is_done: bool,
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Does what goes before all other work. Whatever is less urgent calls this before each
    /// thing that takes a while.
    pub(crate) async fn step(&self) {
        self.pause().await;
        if self.shelves.take_back()
            && let Err(error) = self.survey_take().await
        {
            self.note_problem();
            tracing::warn!(%error, "can't find out what a shelf has that is back");
        }
        if self.is_mend_due() {
            // On the heap, as it would be a part of all other work
            Box::pin(self.mend()).await;
        }
    }

    fn is_mend_due(&self) -> bool {
        let mended = self.mended.borrow();
        mended.as_ref().is_none_or(|last| {
            let wait = if last.is_done { self.options.repair_interval } else { self.options.interval };
            last.at.elapsed() >= wait
                || self.are_more_lost(&last.losses.shelves)
                || !self.survey.borrow().abandoned.is_subset(&last.losses.abandoned)
        })
    }

    /// Whether shelves were lost since these were.
    pub(crate) fn are_more_lost(&self, lost: &BTreeSet<ShelfId>) -> bool {
        !self.shelves.lost().is_subset(lost)
    }

    /// Looks at all groups and all copies, and repairs them. Starts again when more shelves
    /// get lost, as other data may be in danger then.
    async fn mend(&self) {
        loop {
            self.has_young.set(false);
            let mut saved = self.mended.borrow().as_ref().map(|last| last.saved.clone()).unwrap_or_default();
            let surveyed = self.survey_take().await;
            let abandoned = self.survey.borrow().abandoned.clone();
            let losses = Losses { shelves: self.shelves.lost(), abandoned };
            let result = match surveyed {
                Ok(()) => self.mend_with(&losses, &mut saved).await,
                Err(error) => Err(error),
            };
            if matches!(result, Ok(false)) {
                continue;
            }
            if let Err(error) = &result {
                self.note_problem();
                tracing::warn!(%error, "can't look at all copies");
            }
            // From now on, so that there is time for other work, however long it took
            let is_done = result.is_ok() && !self.has_young.get();
            self.mended.replace(Some(Mended { at: Instant::now(), losses, saved, is_done }));
            return;
        }
    }

    /// Returns whether it got to the end before more shelves were lost.
    async fn mend_with(&self, losses: &Losses, saved: &mut Losses) -> Result<bool, Error> {
        let lost = &losses.shelves;
        // What the next loss could destroy goes first. Copies take far less time than to
        // restore as much from a group, but what keeps them from it doesn't stop the groups
        let mut urgent = Ok(true);
        if !losses.are_in(saved) {
            urgent = self.walk(Aim::LastCopies, lost).await;
            if matches!(urgent, Ok(false)) || !self.groups_rescue(lost, true).await {
                return Ok(false);
            }
            if urgent.is_ok() {
                saved.clone_from(losses);
            }
        }
        let walked = self.walk(Aim::All, lost).await;
        if matches!(walked, Ok(false)) || !self.groups_rescue(lost, false).await {
            return Ok(false);
        }
        urgent.and(walked)
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Makes the copies that a chunk should have and hasn't, and forgets those that are lost
    /// or in volumes that are damaged or abandoned once there are enough others. `written_ms` is the time of the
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
            if added.is_empty() {
                return Ok(false);
            }
            // They may come back, after all
            let is_new_shelf = |lost: &&Offset| added.iter().all(|new| new.shelf != lost.shelf);
            kept.extend(lost.iter().filter(is_new_shelf));
        }
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed
        if self.again.call(async || self.catalog.chunk_replace(owner, &chunk.offsets, &kept).await).await? {
            self.count(|numbers| numbers.copies_made += added.len() as u64);
        }
        Ok(is_enough)
    }

    /// Returns how many good copies a chunk has.
    pub(crate) fn copies_left(&self, chunk: &Chunk, written_ms: u64) -> usize {
        chunk.offsets.iter().filter(|offset| self.is_good(offset, written_ms)).count()
    }

    /// Whether a copy is on a shelf that isn't lost, and in a volume that isn't broken.
    fn is_good(&self, offset: &Offset, written_ms: u64) -> bool {
        self.shelves.presence(offset.shelf) != Presence::Lost && !self.is_broken(offset, written_ms)
    }

    /// Whether a copy is in a volume that is gone, has some damage, or was left by a crash.
    /// The copy itself may be fine then.
    fn is_broken(&self, offset: &Offset, written_ms: u64) -> bool {
        let volume = VolumeKey::from(*offset);
        let survey = self.survey.borrow();
        matches!(self.known.get(volume), Some(Known::Damaged { .. }))
            || survey.is_abandoned(volume)
            || survey.is_gone(volume, written_ms)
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

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Reads a chunk from the first of its copies that is good, or restores it. It is always
    /// the one that the catalog lists, also if a disk was put back to an older state and has
    /// others there now.
    pub(crate) async fn chunk_fetch(&self, chunk: &Chunk) -> Result<Bytes, Error> {
        let mut last = Error::NoCopy;
        let (good, others): (Vec<_>, Vec<_>) =
            chunk.offsets.iter().partition(|offset| self.nodes.can_read(offset.shelf));
        for offset in good {
            match self.copy_read(&self.nodes, chunk, offset).await {
                Ok(data) => return Ok(data),
                Err(error) => last = error,
            }
        }
        for offset in &chunk.offsets {
            match self.copy_restore(chunk, *offset).await {
                Ok(Some(data)) => return Ok(data),
                Ok(None) => {}
                Err(error) => last = error,
            }
        }
        // Their nodes have failed a moment ago, but nobody else has it
        for offset in others {
            match self.copy_read(&self.nodes.patient(), chunk, offset).await {
                Ok(data) => return Ok(data),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn copy_read(&self, nodes: &Watched<N>, chunk: &Chunk, offset: Offset) -> Result<Bytes, Error> {
        self.rate.take(chunk.length).await;
        let read = nodes.chunk_read(offset, chunk.crc32c).await;
        let data = read.and_then(|data| check_data(chunk, offset, data));
        data.inspect_err(|error| tracing::debug!(%offset, %error, "can't read a copy"))
    }

    /// Restores a chunk from the other volumes of its group, if it is in one.
    async fn copy_restore(&self, chunk: &Chunk, offset: Offset) -> Result<Option<Bytes>, Error> {
        let find = async || self.catalog.group_find(offset.shelf, offset.volume, Read::Fresh).await;
        let group = self.again.call(find).await?;
        let Some(group) = group else { return Ok(None) };
        let Some(number) = group.number_of(offset.shelf, offset.volume) else { return Ok(None) };
        let Some(volume) = group.data.get(number) else { return Ok(None) };
        // Nobody knows how long the owner is that comes after the data
        let most = ouroblob_shelf::Chunk::max_size(chunk.length);
        let end = volume.length.min(offset.position.saturating_add(most));
        let restored = self.chunk_restore(&group, number, offset.position..end, Way::Direct).await;
        let restored = restored.chunk.ok_or(Error::NotRestored { offset })?;
        check_data(chunk, offset, restored.data.unwrap_or_default()).map(Some)
    }
}

/// Returns the data that was found at an offset if it is that of the chunk.
pub(crate) fn check_data(chunk: &Chunk, offset: Offset, data: Bytes) -> Result<Bytes, Error> {
    let is_it = data.len() as u64 == chunk.length && crc32c(&data) == chunk.crc32c;
    if is_it { Ok(data) } else { Err(Error::OtherChunk { offset }) }
}
