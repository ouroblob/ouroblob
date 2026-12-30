//! How the space of volumes is freed that hold little or nothing that is used.

use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream::Stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::ListedChunk;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::survey::Known;
use crate::survey::Usage;
use crate::view::Presence;
use crate::view::node_pick;

/// How often to look which nodes there are, and what can be deleted.
pub(crate) const PAUSE_EVERY: Duration = Duration::from_secs(5);
/// About how long it may take at most. The rest is for the next time.
const PAUSE_LIMIT: Duration = Duration::from_secs(5);

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Looks which nodes and shelves there are now, and frees the space of what nothing has
    /// used for a while, if that was not done a moment ago. All that takes long calls this
    /// again and again.
    pub(crate) async fn pause(&self) {
        if self.paused.get().is_some_and(|at| at.elapsed() < PAUSE_EVERY) {
            return;
        }
        // Now, too, as others may ask in the meantime
        self.paused.set(Some(Instant::now()));
        if let Err(error) = self.look_around().await {
            self.note_problem();
            tracing::warn!(%error, "can't find out which nodes there are now");
        }
        self.free_due().await;
        self.paused.set(Some(Instant::now()));
    }

    /// Deletes what needs only the last look, and puts off what fails.
    async fn free_due(&self) {
        let start = Instant::now();
        for volume in self.old_volumes() {
            if self.is_due(volume.key) && self.can_ask(volume.key.shelf) {
                self.volume_tend(&volume).await;
            }
            if start.elapsed() >= PAUSE_LIMIT {
                return;
            }
        }
        let groups = self.survey.borrow().all_groups();
        for group in groups {
            if self.is_group_due(&group) && !self.group_tend(&group).await {
                group.data.iter().for_each(|v| {
                    self.known.put_off(VolumeKey { shelf: v.shelf, volume: v.volume });
                });
            }
            if start.elapsed() >= PAUSE_LIMIT {
                return;
            }
        }
    }

    /// Whether a shelf is there, and its node can be expected to answer.
    pub(crate) fn can_ask(&self, shelf: ShelfId) -> bool {
        self.shelves.presence(shelf) == Presence::Here && self.nodes.can_read(shelf)
    }

    fn is_group_due(&self, group: &GroupRecord) -> bool {
        if group.volumes().any(|volume| !self.nodes.can_read(volume.shelf)) {
            return false;
        }
        let is_over = |known| matches!(known, Some(Known::Damaged { is_unused: true, .. }));
        let mut keys = group.data.iter().map(|v| VolumeKey { shelf: v.shelf, volume: v.volume });
        keys.all(|key| self.is_due(key) || is_over(self.known.get(key)))
    }

    /// Whether nothing was used in a volume for so long that nobody reads it any more.
    fn is_due(&self, volume: VolumeKey) -> bool {
        let known = self.known.get(volume);
        matches!(known, Some(Known::Unused { since }) if since.elapsed() >= self.options.delete_delay)
    }
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Frees what it can of the volumes that are in no group. One that fails doesn't stop
    /// the others.
    pub(crate) async fn free_all(&self) {
        for volume in &self.old_volumes() {
            self.step().await;
            if self.survey.borrow().is_free(volume.key) {
                self.volume_tend(volume).await;
            }
        }
    }

    /// Does the next step to free an old volume in no group, if there is one to do now.
    pub(crate) async fn volume_tend(&self, volume: &VolumeInfo) {
        let freed = match volume.kind {
            VolumeKind::Data => self.volume_free(volume).await,
            VolumeKind::Parity => self.parity_free(volume).await,
        };
        if let Err(error) = freed {
            self.note_unknown(volume, &error);
            self.known.put_off(volume.key);
        }
    }

    /// Moves what is used out of the volumes that hold little of it, and are in no group.
    pub(crate) async fn empty_all(&self) {
        for volume in &self.old_volumes() {
            self.step().await;
            if !self.survey.borrow().is_free(volume.key) || !self.can_ask(volume.key.shelf) {
                continue;
            }
            let Some(Known::Used { usage, .. }) = self.known.get(volume.key) else { continue };
            if !usage.is_little(self.options.max_used) {
                continue;
            }
            // Its chunks would be safe, but not those of the others
            match self.volume_is_grouped(volume.key).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => {
                    self.note_unknown(volume, &error);
                    continue;
                }
            }
            match self.volume_empty(volume).await {
                Ok(()) => {
                    self.known.forget(volume.key);
                    self.volume_is_over(volume).await;
                }
                Err(error) => self.note_unknown(volume, &error),
            }
        }
    }

    /// Returns the old volumes that are in no group.
    pub(crate) fn old_volumes(&self) -> Vec<VolumeInfo> {
        let survey = self.survey.borrow();
        let volumes = survey.volumes.values().flat_map(|volumes| volumes.values());
        let old = volumes.filter(|volume| {
            let is_old = volume.closed_ms.is_some_and(|closed_ms| self.is_old(closed_ms));
            is_old && !survey.is_grouped(volume.key)
        });
        old.copied().collect()
    }

    /// Does the next step to free an old volume. An error leaves it as it is.
    async fn volume_free(&self, volume: &VolumeInfo) -> Result<(), Error> {
        if self.volume_is_over(volume).await {
            // The others of a group may need it, whatever is in it
            if self.volume_is_grouped(volume.key).await? {
                return Ok(());
            }
            return self.volume_delete(volume).await;
        }
        Ok(())
    }

    /// Asks again whether a volume is in a group, as whoever has listed the groups may have
    /// missed one.
    async fn volume_is_grouped(&self, volume: VolumeKey) -> Result<bool, Error> {
        let find = async || self.catalog.group_find(volume.shelf, volume.volume, Read::Fresh).await;
        Ok(self.again.call(find).await?.is_some())
    }

    /// Frees parity whose group was never written, or is gone. Nobody reads it.
    async fn parity_free(&self, volume: &VolumeInfo) -> Result<(), Error> {
        match self.known.get(volume.key) {
            Some(Known::Unused { since }) if since.elapsed() >= self.options.delete_delay => {
                // Whoever has listed the groups may have missed one
                if self.volume_is_grouped(volume.key).await? {
                    return Ok(());
                }
                self.volume_delete(volume).await
            }
            Some(Known::Unused { .. }) => Ok(()),
            _ => {
                self.known.set(volume.key, Known::Unused { since: Instant::now() });
                Ok(())
            }
        }
    }

    /// Deletes a volume. Nothing in it was used when it was looked at twice.
    pub(crate) async fn volume_delete(&self, volume: &VolumeInfo) -> Result<(), Error> {
        self.nodes.volume_delete(volume.key).await?;
        self.survey.borrow_mut().volume_forget(volume.key);
        self.count(|numbers| {
            numbers.volumes_freed += 1;
            numbers.bytes_freed += volume.length;
        });
        tracing::debug!(volume = %volume.key, "deleted a volume");
        Ok(())
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Whether something is so old that everybody who wrote to it has told the catalog, or
    /// never will. What nothing uses then stays so.
    pub(crate) fn is_old(&self, since_ms: u64) -> bool {
        let min_age = u64::try_from(self.options.min_age.as_millis()).unwrap_or(u64::MAX);
        now_ms().saturating_sub(since_ms) >= min_age
    }

    /// Looks what is used in an old volume, unless that is known. Returns whether nothing
    /// is, and wasn't either when it was looked at the last time, for those who may still
    /// read something.
    pub(crate) async fn volume_is_over(&self, volume: &VolumeInfo) -> bool {
        let known = self.known.get(volume.key);
        match known {
            Some(Known::Unused { since }) if since.elapsed() < self.options.delete_delay => return false,
            Some(Known::Used { at, .. }) if at.elapsed() < self.options.look_again => return false,
            Some(Known::Damaged { is_unused, .. }) => return is_unused,
            _ => {}
        }
        // It would only take time
        if !self.nodes.can_read(volume.key.shelf) {
            return false;
        }
        let usage = match self.volume_look(volume.key).await {
            Ok(usage) => usage,
            Err(error) => {
                self.note_unknown(volume, &error);
                return false;
            }
        };
        let now = Instant::now();
        if usage.chunks > 0 {
            self.known.set(volume.key, Known::Used { at: now, usage });
            return false;
        }
        if matches!(known, Some(Known::Unused { .. })) {
            return true;
        }
        self.known.set(volume.key, Known::Unused { since: now });
        false
    }

    /// Notes that a volume must stay, since nobody can tell what is used in it.
    pub(crate) fn note_unknown(&self, volume: &VolumeInfo, error: &Error) {
        match error {
            Error::Damaged { .. } => self.known.set(volume.key, Known::damaged()),
            _ if error.may_pass() => {}
            _ => {
                let usage = Usage::unknown(volume.length);
                self.known.set(volume.key, Known::Used { at: Instant::now(), usage });
            }
        }
        self.note_problem();
        tracing::warn!(volume = %volume.key, %error, "a volume stays, as nobody can tell what is used");
    }

    /// Finds out how much of a volume is used.
    async fn volume_look(&self, volume: VolumeKey) -> Result<Usage, Error> {
        self.count(|numbers| numbers.volumes_read += 1);
        let mut chunks = pin!(self.all_chunks(volume));
        let mut usage = Usage::default();
        while let Some(chunk) = chunks.next().await {
            let (size, used) = chunk?;
            usage.all += size;
            if let Some(used) = used {
                usage.chunks += 1;
                usage.bytes += size;
                usage.unique += size / used.chunk.offsets.len().max(1) as u64;
                usage.largest = usage.largest.max(size);
            }
        }
        Ok(usage)
    }
}

/// How many chunks are moved at the same time.
const MOVES: usize = 8;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Moves the used chunks of a volume to others. If it stops early, those that were
    /// moved aren't used in this one any more.
    pub(crate) async fn volume_empty(&self, volume: &VolumeInfo) -> Result<(), Error> {
        let chunks = self.used_chunks(volume.key);
        let moves = chunks.map(move |used| async move { self.chunk_move(used?).await });
        pin!(moves.buffer_unordered(MOVES)).try_collect().await
    }

    /// Writes one more copy of a chunk, and puts it in the place of the one in the
    /// volume that is emptied.
    async fn chunk_move(&self, used: UsedChunk) -> Result<(), Error> {
        let UsedChunk { listed, owner, chunk } = used;
        let from = listed.offset;
        let view = self.view();
        let others: Vec<_> = chunk.offsets.iter().copied().filter(|offset| *offset != from).collect();
        let nodes = (self.nodes_of(&others), view.shelves.get(&from.shelf).copied());
        node_pick(&self.good_nodes(), &nodes.0, nodes.1, chunk.length).ok_or(Error::NoRoom)?;

        let data = self.chunk_fetch(&chunk).await?;
        let started = Stopwatch::start();
        let to =
            self.copies_write((listed.owner, data), 1, nodes, others).await.pop().ok_or(Error::NoRoom)?;
        let moved: Vec<Offset> =
            chunk.offsets.iter().map(|offset| if *offset == from { to } else { *offset }).collect();
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed: the next look finds out
        if self.again.call(async || self.catalog.chunk_replace(&owner, &chunk.offsets, &moved).await).await? {
            self.count(|numbers| numbers.bytes_moved += chunk.length);
        }
        Ok(())
    }

    /// Checks that what was written since `started` is so new that nobody will delete it
    /// before the catalog lists it.
    pub(crate) fn check_is_new(&self, started: Stopwatch) -> Result<(), Error> {
        if started.elapsed() < self.options.max_write_time { Ok(()) } else { Err(Error::TooSlow) }
    }
}

/// How many chunks are looked up in the catalog at the same time.
const LOOKUPS: usize = 32;

/// How much a node reads at once while it looks for the chunks of a volume.
const READ_AHEAD: u64 = 1 << 20;

/// About what a chunk takes besides its data and its owner.
pub(crate) const OVERHEAD: u64 = 64;

/// A chunk in a volume that its owner lists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UsedChunk {
    pub(crate) listed: ListedChunk,
    pub(crate) owner: ChunkOwner,
    /// The chunk as its owner lists it, with all its copies.
    pub(crate) chunk: Chunk,
}

impl<C: Catalog, M, N: Nodes> Compactor<C, M, N> {
    /// Goes through the chunks of a volume that nobody writes to any more, and returns
    /// those that are used.
    ///
    /// If it ends without an error, all others are not used, and if they are old enough,
    /// they never will be. After an error, nobody knows: whatever can't be read or
    /// understood, or looked up, counts as used.
    pub(crate) fn used_chunks(&self, volume: VolumeKey) -> impl Stream<Item = Result<UsedChunk, Error>> {
        self.all_chunks(volume).filter_map(async |found| found.map(|(_, used)| used).transpose())
    }

    /// Like [`Self::used_chunks`], but returns something for the others, too. The number is
    /// about how much of the volume a chunk takes.
    pub(crate) fn all_chunks(
        &self,
        volume: VolumeKey,
    ) -> impl Stream<Item = Result<(u64, Option<UsedChunk>), Error>> {
        let paced = self.nodes.chunk_list(volume).then(move |listed| async move {
            if let Ok(ListedChunk { length, owner, .. }) = &listed {
                // The node leaves out most of a large one
                self.rate.take((*length).min(READ_AHEAD) + owner.len() as u64).await;
            }
            listed
        });
        let looked_up = paced.map(move |listed: Result<ListedChunk, Error>| async move {
            let listed = listed?;
            let size = listed.length + listed.owner.len() as u64 + OVERHEAD;
            Ok((size, self.look_up(volume, listed).await?))
        });
        looked_up.buffered(LOOKUPS)
    }

    /// Finds out whether a chunk that is in a volume is used.
    pub(crate) async fn look_up(
        &self,
        volume: VolumeKey,
        listed: ListedChunk,
    ) -> Result<Option<UsedChunk>, Error> {
        let owner = str::from_utf8(&listed.owner).ok().and_then(|owner| owner.parse::<ChunkOwner>().ok());
        let owner = owner.ok_or_else(|| Error::Unknown {
            volume,
            reason: format!("nobody knows whose the chunk at {} is", listed.offset),
        })?;
        let found = self.again.call(async || self.catalog.chunk_find(&owner, listed.offset).await).await?;
        Ok(found.map(|chunk| UsedChunk { listed, owner, chunk }))
    }
}
