//! How new groups are made of data that is old, or in danger.

use std::collections::VecDeque;
use std::mem;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use compio::time::timeout;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::try_join_all;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::GroupVolume;
use ouroblob_group::Scheme;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::Node;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::group_source::Source;
use crate::group_source::Taken;
use crate::group_writer::GroupWriter;
use crate::known::Known;
use crate::known::Usage;
use crate::placement::node_pick;
use crate::watched::Watched;

/// How often to try with other nodes if one fails, or damages the new group.
pub(crate) const ATTEMPTS: u32 = 3;
/// How long a node gets no volumes of groups after it has damaged one.
const DISTRUST: Duration = Duration::from_secs(24 * 60 * 60);
/// How many records are changed at the same time.
const CHANGES: usize = 32;

/// A chunk that is in a new group, and not yet in the catalog.
struct Moved {
    owner: ChunkOwner,
    length: u64,
    old: Vec<Offset>,
    new: Offset,
}

/// How it went to move the chunks of a volume.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Moves {
    /// Whether all were moved.
    pub(crate) is_whole: bool,
    /// Whether it makes sense to try those again soon that were not.
    pub(crate) may_pass: bool,
}

impl Default for Moves {
    fn default() -> Self {
        Self { is_whole: true, may_pass: false }
    }
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Makes groups of the sources and of the old volumes that are in none, as long as
    /// there is enough for a full one.
    pub(crate) async fn groups_make(
        &self,
        scheme: Scheme,
        mut sources: VecDeque<Source>,
    ) -> Result<(), Error> {
        sources.extend(self.old_sources());
        let full = self.options.group_volume * scheme.data() as u64;
        loop {
            self.step().await;
            if sources.iter().map(|source| source.bytes).sum::<u64>() < full {
                return Ok(());
            }
            let mut attempt = 1;
            loop {
                let limit = self.options.group_volume;
                let Some(writer) = self.group_begin(scheme, limit) else { return Ok(()) };
                match self.group_make(writer, &mut sources).await {
                    Err(error) if attempt < ATTEMPTS && error.is_of_node() => attempt += 1,
                    result => {
                        result?;
                        break;
                    }
                }
            }
        }
    }

    /// Finds nodes for a new group whose volumes get about so many bytes, if there are enough
    /// with room.
    pub(crate) fn group_begin(&self, scheme: Scheme, limit: u64) -> Option<GroupWriter<'_, Watched<N>>> {
        Some(GroupWriter::new(&self.nodes, scheme, self.pick_places(scheme, limit)?, limit))
    }

    /// Returns how large the volumes of a group must be for all that these sources have. If
    /// that is little, they are smaller rather than empty.
    pub(crate) fn limit_for(&self, scheme: Scheme, sources: &VecDeque<Source>) -> u64 {
        let bytes: u64 = sources.iter().map(|source| source.bytes).sum();
        let largest = sources.iter().map(|source| source.largest).max().unwrap_or_default();
        let share = bytes.div_ceil(scheme.data() as u64);
        // No volume can be filled to the last byte
        let most = self.options.group_volume;
        (share + share / 20 + largest).clamp(most / 256, 2 * most)
    }

    /// The old volumes in no group that have something that is used.
    fn old_sources(&self) -> Vec<Source> {
        let volumes = self.old_volumes().into_iter().filter(|volume| volume.kind == VolumeKind::Data);
        let sources = volumes.filter_map(|volume| {
            let usage = match self.known.get(volume.key)? {
                Known::Used { usage, .. } => usage,
                // Some of it may be readable
                Known::Damaged { is_unused: false, .. } if !self.is_saved(volume.key) => Usage::default(),
                _ => return None,
            };
            let Usage { unique: bytes, largest, .. } = usage;
            Some(Source { volume: volume.key, bytes, largest, restored: None })
        });
        sources.collect()
    }

    /// Makes one group of what the first sources have, and removes those that are done.
    /// Returns whether all that they have was moved. After an error, all sources are still
    /// there, and nodes that have failed are not taken again for a while.
    pub(crate) async fn group_make(
        &self,
        writer: GroupWriter<'_, Watched<N>>,
        sources: &mut VecDeque<Source>,
    ) -> Result<bool, Error> {
        let mut done = Vec::new();
        let result = self.group_write(writer, sources, &mut done).await;
        if result.is_err() {
            done.into_iter().rev().for_each(|(source, _)| sources.push_front(source));
        }
        // Only what was just written is checked like that
        if let Err(Error::Damaged { volume, .. }) = &result
            && let Some(node) = self.view().shelves.get(&volume.shelf)
        {
            self.distrusted.borrow_mut().insert(*node, Instant::now());
        }
        result
    }

    async fn group_write(
        &self,
        mut writer: GroupWriter<'_, Watched<N>>,
        sources: &mut VecDeque<Source>,
        done: &mut Vec<(Source, Moves)>,
    ) -> Result<bool, Error> {
        let started = Stopwatch::start();
        let (taken, mut moved) = (Taken::default(), Vec::new());
        while let Some(source) = sources.front() {
            let Some(moves) = self.source_write(source, &taken, &mut writer, &mut moved).await? else {
                break;
            };
            done.extend(sources.pop_front().map(|source| (source, moves)));
        }
        if !moved.is_empty() {
            let group = writer.finish(&self.rate).await?;
            // One with a hole would be worse than the copies
            let check = |volume: &GroupVolume| {
                self.nodes.volume_read(VolumeKey { shelf: volume.shelf, volume: volume.volume }, 0..1)
            };
            try_join_all(group.volumes().map(check)).await?;
            self.check_is_new(started)?;
            // Before any chunk is said to be there, so that it can be restored from then on
            self.again.call(async || self.catalog.group_create(&group).await).await?;
            self.count(|numbers| numbers.groups_made += 1);
            tracing::debug!(group = %group.id, chunks = moved.len(), "made a group");
            self.survey.borrow_mut().add_new_group(group);
            let changes = stream::iter(mem::take(&mut moved)).map(|chunk| self.chunk_regroup(chunk, started));
            pin!(changes.buffer_unordered(CHANGES)).try_collect::<()>().await?;
        }
        let is_whole = done.iter().all(|(_, moves)| moves.is_whole);
        for (source, moves) in done {
            self.source_done(source, *moves).await;
        }
        Ok(is_whole)
    }

    /// Notes that all that can be moved out of a volume was moved, and looks whether nothing
    /// in it is used any more, so that its space is free soon.
    pub(crate) async fn source_done(&self, source: &Source, moves: Moves) {
        let volume = source.volume;
        if matches!(self.known.get(volume), Some(Known::Used { .. })) {
            self.known.forget(volume);
        }
        let is_damaged = !moves.is_whole && !moves.may_pass;
        if is_damaged && source.restored.is_none() && self.survey.borrow().is_grouped(volume) {
            // The others of the group may restore what can't be read in it
            self.known.set(volume, Known::damaged());
            return;
        }
        if !moves.may_pass {
            self.note_saved(volume);
        }
        let info = self.survey.borrow().volume(volume);
        if let Some(info) = info.filter(|info| info.closed_ms.is_some_and(|at| self.is_old(at))) {
            self.volume_is_over(&info).await;
        }
    }

    /// Writes the used chunks of a volume. Returns nothing if the group is full.
    async fn source_write(
        &self,
        source: &Source,
        taken: &Taken,
        writer: &mut GroupWriter<'_, Watched<N>>,
        moved: &mut Vec<Moved>,
    ) -> Result<Option<Moves>, Error> {
        let mut moves = Moves::default();
        let mut chunks = pin!(self.source_chunks(source, taken));
        loop {
            let chunk = match timeout(writer.patience(), chunks.next()).await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => return Ok(Some(moves)),
                Err(_) => {
                    // The node would give up on it. The next chunk gets another volume
                    writer.volume_close().await?;
                    continue;
                }
            };
            let (used, data) = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    // The others can be saved all the same
                    self.note_unmoved(source.volume, &error, &mut moves);
                    continue;
                }
            };
            let Some(new) = writer.chunk_write(used.listed.owner, data).await? else { return Ok(None) };
            let (length, old) = (used.chunk.length, used.chunk.offsets);
            moved.push(Moved { owner: used.owner, length, old, new });
        }
    }

    pub(crate) fn note_unmoved(&self, volume: VolumeKey, error: &Error, moves: &mut Moves) {
        moves.is_whole = false;
        moves.may_pass |= !matches!(error, Error::Damaged { .. } | Error::NotRestored { .. });
        self.note_problem();
        tracing::warn!(%volume, %error, "can't move a chunk out of a volume");
    }

    /// Tells the catalog that a chunk is in a group now, which takes the place of all its
    /// copies.
    async fn chunk_regroup(&self, chunk: Moved, started: Stopwatch) -> Result<(), Error> {
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed
        if self
            .again
            .call(async || self.catalog.chunk_replace(&chunk.owner, &chunk.old, &[chunk.new]).await)
            .await?
        {
            self.count(|numbers| numbers.bytes_moved += chunk.length);
        }
        Ok(())
    }

    /// Returns a node for each volume of a group, all of them different, if there are enough
    /// with room. One whose disk has damaged a new volume isn't used for a while.
    fn pick_places(&self, scheme: Scheme, volume: u64) -> Option<Vec<NodeId>> {
        let mut distrusted = self.distrusted.borrow_mut();
        distrusted.retain(|_, at| at.elapsed() < DISTRUST);
        // A node that others can't reach takes no whole volumes
        let is_fit =
            |node: &&Node| !node.record.replica_address.is_empty() && !distrusted.contains_key(&node.id);
        let nodes: Vec<_> = self.good_nodes().iter().filter(is_fit).cloned().collect();
        let mut places = Vec::new();
        while places.len() < scheme.volumes() {
            places.push(node_pick(&nodes, &places, None, volume)?);
        }
        Some(places)
    }
}
