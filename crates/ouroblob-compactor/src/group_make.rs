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
use ouroblob_meta::Node;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::cluster_view::ClusterView;
use crate::group_source::Source;
use crate::group_source::Taken;
use crate::group_writer::GroupWriter;
use crate::known::Known;
use crate::placement::node_pick;
use crate::survey::Survey;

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

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Makes groups of the sources and of the old volumes that are in none, as long as
    /// there is enough for a full one, or something is urgent.
    pub(crate) async fn groups_make(
        &self,
        view: &ClusterView,
        survey: &mut Survey,
        scheme: Scheme,
        mut sources: VecDeque<Source>,
    ) -> Result<(), Error> {
        sources.extend(self.old_sources(survey));
        let full = self.options.group_volume * scheme.data() as u64;
        loop {
            let bytes = sources.iter().map(|source| source.bytes).sum::<u64>();
            if bytes < full && !sources.iter().any(|source| source.is_urgent) {
                return Ok(());
            }
            let Some(places) = self.pick_places(view, scheme) else { return Ok(()) };
            // Smaller volumes rather than empty ones
            let limit = (bytes / scheme.data() as u64).clamp(full / 1024, self.options.group_volume);
            let writer = GroupWriter::new(&self.nodes, scheme, places, limit);
            match self.group_make(survey, writer, &mut sources).await {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                Err(error) => {
                    if let Error::Damaged { volume, .. } = &error
                        && let Some(node) = view.shelves.get(&volume.shelf)
                    {
                        self.distrusted.borrow_mut().insert(*node, Instant::now());
                    }
                    return Err(error);
                }
            }
        }
    }

    /// The old volumes in no group that have something that is used.
    fn old_sources(&self, survey: &Survey) -> Vec<Source> {
        let volumes = self.old_volumes(survey).filter(|volume| volume.kind == VolumeKind::Data);
        let sources = volumes.filter_map(|volume| {
            let bytes = match self.known.get(volume.key)? {
                Known::Used { usage, .. } => usage.unique,
                // Some of it may be readable
                Known::Damaged { is_unused: false, .. } if !self.is_saved(volume.key) => 0,
                _ => return None,
            };
            Some(Source { volume: volume.key, bytes, is_urgent: false, restored: None })
        });
        sources.collect()
    }

    /// Makes one group of what the first sources have, and removes those that are done.
    /// Returns whether there was anything.
    async fn group_make(
        &self,
        survey: &mut Survey,
        mut writer: GroupWriter<'_, N>,
        sources: &mut VecDeque<Source>,
    ) -> Result<bool, Error> {
        let started = Stopwatch::start();
        let (taken, mut moved, mut done) = (Taken::default(), Vec::new(), Vec::new());
        while let Some(source) = sources.front() {
            let Some(is_whole) = self.source_write(source, &taken, &mut writer, &mut moved).await? else {
                break;
            };
            done.push((source.volume, is_whole));
            sources.pop_front();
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
            self.catalog.group_create(&group).await?;
            self.count(|numbers| numbers.groups_made += 1);
            tracing::debug!(group = %group.id, chunks = moved.len(), "made a group");
            survey.add_group(group);
            let changes = stream::iter(mem::take(&mut moved)).map(|chunk| self.chunk_regroup(chunk, started));
            pin!(changes.buffer_unordered(CHANGES)).try_collect::<()>().await?;
        }
        let is_any = !done.is_empty() || !taken.borrow().is_empty();
        for (volume, is_whole) in done {
            // The next look finds that nothing in it is used
            if matches!(self.known.get(volume), Some(Known::Used { .. })) {
                self.known.forget(volume);
            }
            if is_whole {
                self.note_saved(volume);
            }
        }
        Ok(is_any)
    }

    /// Writes the used chunks of a volume. Returns whether these were all, or nothing if the
    /// group is full.
    async fn source_write(
        &self,
        source: &Source,
        taken: &Taken,
        writer: &mut GroupWriter<'_, N>,
        moved: &mut Vec<Moved>,
    ) -> Result<Option<bool>, Error> {
        let mut is_whole = true;
        let mut chunks = pin!(self.source_chunks(source, taken));
        loop {
            let chunk = match timeout(writer.patience(), chunks.next()).await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => return Ok(Some(is_whole)),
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
                    is_whole &= matches!(error, Error::Damaged { .. });
                    self.note_problem();
                    tracing::warn!(volume = %source.volume, %error, "can't move a chunk to a new group");
                    continue;
                }
            };
            let Some(new) = writer.chunk_write(used.listed.owner, data).await? else { return Ok(None) };
            let (length, old) = (used.chunk.length, used.chunk.offsets);
            moved.push(Moved { owner: used.owner, length, old, new });
        }
    }

    /// Tells the catalog that a chunk is in a group now, which takes the place of all its
    /// copies.
    async fn chunk_regroup(&self, chunk: Moved, started: Stopwatch) -> Result<(), Error> {
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed
        if self.catalog.chunk_replace(&chunk.owner, &chunk.old, &[chunk.new]).await? {
            self.count(|numbers| numbers.bytes_moved += chunk.length);
        }
        Ok(())
    }

    /// Returns a node for each volume of a group, all of them different, if there are enough
    /// with room. One whose disk has damaged a new volume isn't used for a while.
    fn pick_places(&self, view: &ClusterView, scheme: Scheme) -> Option<Vec<NodeId>> {
        let mut distrusted = self.distrusted.borrow_mut();
        distrusted.retain(|_, at| at.elapsed() < DISTRUST);
        // A node that others can't reach takes no whole volumes
        let is_fit =
            |node: &&Node| !node.record.replica_address.is_empty() && !distrusted.contains_key(&node.id);
        let nodes: Vec<_> = view.nodes.iter().filter(is_fit).cloned().collect();
        let mut places = Vec::new();
        while places.len() < scheme.volumes() {
            places.push(node_pick(&nodes, &places, None)?);
        }
        Some(places)
    }
}
