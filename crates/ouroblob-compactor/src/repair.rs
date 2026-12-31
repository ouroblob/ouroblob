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
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;
use ouroblob_types::crc32c;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::restore::Way;
use crate::survey::Known;
use crate::view::Others;
use crate::view::Presence;
use crate::view::node_pick;
use crate::walk::Aim;
use crate::watched::Purpose;
use crate::watched::Watched;

/// What has lost copies, or may have.
#[derive(Clone, Debug, Default)]
struct Losses {
    /// Also those that should become empty.
    shelves: BTreeSet<ShelfId>,
    /// The volumes that a crash has left.
    abandoned: BTreeSet<VolumeKey>,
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
        // Whoever has it may repair for a long time, and everything else waits for that
        let _stepping = self.stepping.lock().await;
        // It may have been stopped in the middle of that
        self.nodes.rates.is_repair.set(false);
        self.pause().await;
        if self.shelves.are_back.take()
            && let Err(error) = self.survey_take().await
        {
            self.note_problem();
            tracing::warn!(%error, "can't find out what a shelf has that is back");
        }

        // Whether to look at all groups and all copies: after a while, and at once if more is lost
        let is_due = self.mended.borrow().as_ref().is_none_or(|last| {
            let wait = if last.is_done { self.options.repair_interval } else { self.options.interval };
            last.at.elapsed() >= wait
                || self.are_more_lost(&last.losses.shelves)
                || !self.survey.borrow().abandoned.is_subset(&last.losses.abandoned)
        });
        if !is_due {
            return;
        }
        let mend = async {
            // Starts again when more shelves get lost, as other data may be in danger then
            loop {
                self.has_young.set(false);
                let surveyed = self.survey_take().await;
                let abandoned = self.survey.borrow().abandoned.clone();
                let losses = Losses { shelves: self.lost_shelves(), abandoned };
                let lost = &losses.shelves;
                let mut saved =
                    self.mended.borrow().as_ref().map(|last| last.saved.clone()).unwrap_or_default();

                // What the next loss could destroy goes first. Copies take far less time than to
                // restore as much from a group, but what keeps them from it doesn't stop the
                // groups
                let is_surveyed = surveyed.is_ok();
                let mut result = surveyed;
                let is_saved = lost.is_subset(&saved.shelves) && losses.abandoned.is_subset(&saved.abandoned);
                if is_surveyed && !is_saved {
                    let walked = self.walk(Aim::LastCopies, lost).await;
                    if matches!(walked, Ok(false)) || !self.groups_rescue(lost, true).await {
                        continue;
                    }
                    if walked.is_ok() {
                        saved.clone_from(&losses);
                    }
                    result = walked.map(|_| ());
                }
                // Then all others
                if is_surveyed {
                    let walked = self.walk(Aim::All, lost).await;
                    if matches!(walked, Ok(false)) || !self.groups_rescue(lost, false).await {
                        continue;
                    }
                    result = result.and(walked.map(|_| ()));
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
        };
        self.nodes.rates.is_repair.set(true);
        // On the heap, as it would be a part of all other work
        Box::pin(mend).await;
        self.nodes.rates.is_repair.set(false);
    }

    /// Whether shelves were lost since these were.
    pub(crate) fn are_more_lost(&self, lost: &BTreeSet<ShelfId>) -> bool {
        !self.lost_shelves().is_subset(lost)
    }

    /// Returns the shelves whose data must be somewhere else: those that are lost, and those
    /// that should become empty.
    fn lost_shelves(&self) -> BTreeSet<ShelfId> {
        let mut lost = self.shelves.lost();
        lost.extend(self.view().leaving.keys());
        lost
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Makes the copies that a chunk should have and hasn't, and forgets those that are lost,
    /// on shelves that should become empty, or in volumes that are damaged or abandoned once
    /// there are enough others. `written_ms` is the time of the record. Returns whether there
    /// are enough now.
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
        let mut added = Vec::new();
        let (places, missing) = (self.places_of(&kept), replicas.saturating_sub(kept.len()));
        if missing > 0 && node_pick(&self.good_nodes(), &places, chunk.length, &self.nodes.rates).is_some() {
            let data = self.chunk_fetch(chunk).await?;
            let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
            // Also not where one is that is lost, as that shelf may come back
            let others = chunk.offsets.iter().copied().filter(|offset| !self.is_broken(offset, written_ms));
            added = self.copies_write((owner, data), missing, places, others.collect()).await;
        }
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
        if self
            .again
            .call(async || {
                self.catalog
                    .chunk_replace(owner, &chunk.offsets, &kept, started, self.options.max_write_time)
                    .await
            })
            .await?
        {
            self.count(|numbers| numbers.copies_made += added.len() as u64);
        }
        Ok(is_enough)
    }

    /// Returns how many good copies a chunk has.
    pub(crate) fn copies_left(&self, chunk: &Chunk, written_ms: u64) -> usize {
        chunk.offsets.iter().filter(|offset| self.is_good(offset, written_ms)).count()
    }

    /// Whether a copy is on a shelf that isn't lost, and in a volume that isn't broken.
    pub(crate) fn is_good(&self, offset: &Offset, written_ms: u64) -> bool {
        self.shelves.presence(offset.shelf) != Presence::Lost && !self.is_broken(offset, written_ms)
    }

    /// Whether a copy is bad, or in a volume that is gone, has some damage, or was left by a
    /// crash, or on a shelf that should become empty. The copy itself may be fine then.
    fn is_broken(&self, offset: &Offset, written_ms: u64) -> bool {
        let volume = VolumeKey::from(*offset);
        let survey = self.survey.borrow();
        let is_listed = survey.volumes.get(&volume.shelf).is_none_or(|all| all.contains_key(&volume));
        // One that was made after the list is not in it
        let is_gone = !is_listed && written_ms < survey.began_ms && !survey.written.contains(&volume);
        is_gone
            || self.view().leaving.contains_key(&volume.shelf)
            || self.bad.borrow().contains(offset)
            || survey.is_abandoned(volume)
            || matches!(self.known.get(volume), Some(Known::Damaged { .. }))
    }

    /// Returns where these copies are.
    pub(crate) fn places_of(&self, offsets: &[Offset]) -> Others {
        let view = self.view();
        let nodes = offsets.iter().filter_map(|offset| view.shelves.get(&offset.shelf).copied()).collect();
        let zones = offsets.iter().filter_map(|offset| view.zones.get(offset.shelf).map(str::to_owned));
        Others { nodes, zones: zones.collect(), ..Others::default() }
    }

    /// Returns the nodes that can be expected to take new data.
    pub(crate) fn good_nodes(&self) -> Vec<Node> {
        let is_good = |node: &&Node| {
            self.nodes.is_good(node.id, Purpose::Write) && self.nodes.is_good(node.id, Purpose::Read)
        };
        self.view().nodes.iter().filter(is_good).cloned().collect()
    }

    /// Writes up to `count` copies of a chunk, with its owner, each to another node next to
    /// those that are in `places`, and returns where they are. It goes on with the next node if
    /// one fails. None comes to a shelf or node that has one of the `others`.
    pub(crate) async fn copies_write(
        &self,
        (owner, data): (Bytes, Bytes),
        count: usize,
        mut places: Others,
        mut others: Vec<Offset>,
    ) -> Vec<Offset> {
        let (mut added, mut failed) = (Vec::new(), Vec::new());
        while added.len() < count {
            let mut nodes = self.good_nodes();
            nodes.retain(|node| !failed.contains(&node.id));
            let Some(node) = node_pick(&nodes, &places, data.len() as u64, &self.nodes.rates) else {
                break;
            };
            let write = async {
                let offset =
                    self.nodes.chunk_write(node, owner.clone(), data.clone(), places.frees_space).await?;
                self.survey.borrow_mut().written.insert(offset.into());
                // Whatever was known when the node was picked
                self.place_check(offset, &others).await?;
                Ok::<_, Error>(offset)
            };
            match write.await {
                Ok(offset) => {
                    added.push(offset);
                    others.push(offset);
                    places.add(&nodes, node);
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

    /// Fails unless a new copy is at a good place next to the `others` of its chunk: on another
    /// node than each of them. If the others have changed since, it must be checked again.
    pub(crate) async fn place_check(&self, offset: Offset, others: &[Offset]) -> Result<(), Error> {
        let owner = async |shelf| self.cluster.shelf_owner(shelf).await.map_err(Error::Cluster);
        let node = owner(offset.shelf).await?;
        for other in others {
            if other.shelf == offset.shelf || node.is_none() || owner(other.shelf).await? == node {
                return Err(Error::SamePlace { offset });
            }
        }
        Ok(())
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
            // From the other volumes of its group, if it is in one
            let restore = async {
                let find = async || self.catalog.group_find(offset.shelf, offset.volume, Read::Fresh).await;
                let Some(group) = self.again.call(find).await? else { return Ok(None) };
                let Some(number) = group.number_of(offset.shelf, offset.volume) else { return Ok(None) };
                let Some(volume) = group.data.get(number) else { return Ok(None) };
                // Nobody knows how long the owner is that comes after the data
                let most = ouroblob_shelf::Chunk::max_size(chunk.length);
                let range = offset.position..volume.length.min(offset.position.saturating_add(most));
                // The volume can have another chunk there, which is good in itself
                let mut last = Error::NotRestored { offset: *offset };
                for way in [Way::Direct, Way::Others] {
                    let restored = self.chunk_restore(&group, number, range.clone(), way).await;

                    let Some(found) = restored.chunk else { break };
                    match check_data(chunk, *offset, found.data.unwrap_or_default()) {
                        Ok(data) => return Ok(Some(data)),
                        Err(error) => last = error,
                    }
                }
                Err(last)
            };
            match restore.await {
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
        self.nodes.take(offset.shelf, chunk.length).await;
        let read = nodes.chunk_read(offset, chunk.crc32c).await;
        let data = read.and_then(|data| check_data(chunk, offset, data));
        data.inspect_err(|error| tracing::debug!(%offset, %error, "can't read a copy"))
    }
}

/// Returns the data that was found at an offset if it is that of the chunk.
pub(crate) fn check_data(chunk: &Chunk, offset: Offset, data: Bytes) -> Result<Bytes, Error> {
    let is_it = data.len() as u64 == chunk.length && crc32c(&data) == chunk.crc32c;
    if is_it { Ok(data) } else { Err(Error::OtherChunk { offset }) }
}
