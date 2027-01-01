//! How the space of volumes is freed that hold little or nothing that is used.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use futures_util::stream::Stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Place;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::ListedChunk;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::survey::Known;
use crate::survey::Usage;
use crate::view::Others;
use crate::view::Presence;
use crate::view::node_pick;

/// How often to look which nodes there are, and what can be deleted.
pub(crate) const PAUSE_EVERY: Duration = Duration::from_secs(5);
/// About how long it may take at most. The rest is for the next time.
const PAUSE_LIMIT: Duration = Duration::from_secs(5);
/// How many chunks of a volume are moved at the same time.
const MOVES: usize = 8;
/// On how many shelves something is done at the same time.
const SHELVES: usize = 32;

/// How many bytes have come to which shelves.
pub(crate) type Landed = RefCell<BTreeMap<ShelfId, u64>>;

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
        // Also for those that look at the catalog now
        self.keys_watch().await;
        if self.guards_check(Instant::now()).await.is_err() {
            self.paused.set(Some(Instant::now()));
            return;
        }

        // Deletes what needs only the last look, and puts off what fails
        let is_due = |volume: VolumeKey| {
            let known = self.known.get(volume);
            matches!(known, Some(Known::Unused { since, .. }) if since.elapsed() >= self.options.delete_delay)
        };
        let start = Instant::now();
        for volume in self.old_volumes() {
            if start.elapsed() < PAUSE_LIMIT && is_due(volume.key) && self.can_ask(volume.key.shelf) {
                self.volume_tend(&volume).await;
            }
        }
        let groups = self.survey.borrow().all_groups();
        for group in groups {
            let is_over = |key| {
                is_due(key) || matches!(self.known.get(key), Some(Known::Damaged { is_unused: true, .. }))
            };
            let mut keys = group.data.iter().map(|v| VolumeKey { shelf: v.shelf, volume: v.volume });
            if start.elapsed() < PAUSE_LIMIT
                && group.volumes().all(|volume| self.nodes.can_read(volume.shelf))
                && keys.all(is_over)
                && !self.group_tend(&group).await
            {
                group.data.iter().for_each(|v| {
                    self.known.put_off(VolumeKey { shelf: v.shelf, volume: v.volume });
                });
            }
        }
        self.paused.set(Some(Instant::now()));
    }

    /// Whether a shelf is there, and its node can be expected to answer.
    pub(crate) fn can_ask(&self, shelf: ShelfId) -> bool {
        self.shelves.presence(shelf) == Presence::Here && self.nodes.can_read(shelf)
    }

    /// Frees what it can of the volumes that are in no group. One that fails doesn't stop
    /// the others.
    pub(crate) async fn free_all(&self) {
        let free = async |volume: VolumeInfo| {
            if self.survey.borrow().is_free(volume.key) {
                self.volume_tend(&volume).await;
            }
        };
        self.each_volume(self.old_volumes(), free).await;
    }

    /// Does the next step to free an old volume in no group, if there is one to do now.
    pub(crate) async fn volume_tend(&self, volume: &VolumeInfo) {
        let is_over = match (volume.kind, self.known.get(volume.key)) {
            (VolumeKind::Data, _) => self.volume_is_over(volume).await,
            // Nobody reads parity whose group was never written, or is gone
            (VolumeKind::Parity, Some(Known::Unused { since, .. })) => {
                since.elapsed() >= self.options.delete_delay
            }
            (VolumeKind::Parity, _) => {
                let known = Known::Unused { since: Instant::now(), namespaces: BTreeSet::new() };
                self.known.set(volume.key, known);
                false
            }
        };
        if !is_over {
            return;
        }
        let free = async {
            self.guards_check(Instant::now()).await?;
            // The others of a group may need it, whatever is in it
            if self.volume_is_grouped(volume.key).await? { Ok(()) } else { self.volume_delete(volume).await }
        };
        if let Err(error) = free.await {
            self.note_unknown(volume, &error);
            self.known.put_off(volume.key);
        }
    }

    /// Moves what is used out of the volumes that hold little of it, and are in no group.
    pub(crate) async fn empty_all(&self) {
        let empty = async |volume: VolumeInfo| {
            if !self.survey.borrow().is_free(volume.key) || !self.can_ask(volume.key.shelf) {
                return;
            }
            let Some(Known::Used { usage, .. }) = self.known.get(volume.key) else { return };
            // Without any, it waits for those who may still read what has moved
            if usage.chunks > 0 && usage.is_little(self.options.max_used) {
                self.volume_empty(&volume, None).await;
            }
        };
        self.each_volume(self.old_volumes(), empty).await;
    }

    /// Moves what is used out of an old volume that is in no group: anywhere, but best to the
    /// same node, or only to one of these nodes, and best to the first. What can't go to any of
    /// them stays then. It notes how many bytes they have put on which shelves, and stops if most
    /// come to the same one again.
    pub(crate) async fn volume_empty(&self, volume: &VolumeInfo, only: Option<(&[NodeId], &Landed)>) {
        // Its chunks would be safe, but not those of the others
        match self.volume_is_grouped(volume.key).await {
            Ok(true) => return,
            Ok(false) => {}
            Err(error) => return self.note_unknown(volume, &error),
        }
        // Writes one more copy of each used chunk, and puts it in the place of the one in
        // this volume. If that stops early, those that were moved aren't used in it any more
        let moves = self.used_chunks(volume.key).map(|used| async {
            let UsedChunk { listed, owner, mut chunk } = used?;
            let _slot = self.chunk_slots.take().await;
            let from = listed.offset;
            if let Some((_, landed)) = only {
                let landed = landed.borrow();
                if landed.get(&from.shelf).is_some_and(|same| 2 * same > landed.values().sum()) {
                    return Ok(());
                }
            }
            let others: Vec<_> = chunk.offsets.iter().copied().filter(|offset| *offset != from).collect();
            // In a zone with at most as many of the others as where it is now
            let (view, places) = (self.view(), self.places_of(&others));
            let most = view.zones.get(from.shelf).map(|zone| places.count_in(zone));
            let mut places = Others { preferred: view.shelves.get(&from.shelf).copied(), most, ..places };
            let nodes = self.good_nodes();
            // One that holds little is freed for that. Others move only to be somewhere else
            places.frees_space = only.is_none();
            if let Some((only, _)) = only {
                places.preferred = only.first().copied();
                places.nodes.extend(nodes.iter().map(|node| node.id).filter(|id| !only.contains(id)));
            }
            if node_pick(&nodes, &places, chunk.length, &self.nodes.rates).is_none() {
                return if only.is_some() { Ok(()) } else { Err(Error::NoRoom) };
            }

            let data = self.chunk_fetch(&chunk).await?;
            let started = Stopwatch::start();
            let written = self.copies_write((listed.owner, data), 1, places, others).await.pop();
            let to = written.ok_or(Error::NoRoom)?;
            // The node may have picked the same disk again
            if let Some((_, landed)) = only {
                *landed.borrow_mut().entry(to.shelf).or_default() += chunk.length;
                if to.shelf == from.shelf {
                    return Ok(());
                }
            }
            loop {
                let new = |offset: &Offset| if *offset == from { to } else { *offset };
                let moved: Vec<_> = chunk.offsets.iter().map(new).collect();
                self.check_is_new(started)?;
                let replace = async || {
                    self.catalog
                        .chunk_replace(&owner, &chunk.offsets, &moved, started, self.options.max_write_time)
                        .await
                };
                if self.again.call(replace).await? {
                    self.count(|numbers| numbers.bytes_moved += chunk.length);
                    return Ok::<_, Error>(());
                }
                // It was deleted, or another copy was moved at the same time, maybe to where
                // this one should be now. Then it stays where it is
                let find = async || self.catalog.chunk_find(&owner, from).await;
                let Some(now) = self.again.call(find).await? else { return Ok(()) };
                let others: Vec<_> = now.offsets.iter().copied().filter(|offset| *offset != from).collect();
                let (view, places) = (self.view(), self.places_of(&others));
                let crowd = |at: Offset| view.zones.get(at.shelf).map_or(0, |zone| places.count_in(zone));
                if crowd(to) > crowd(from) {
                    return Ok(());
                }
                self.place_check(to, &others).await?;
                chunk = now;
            }
        });
        match pin!(moves.buffer_unordered(MOVES)).try_collect::<()>().await {
            Ok(()) => {
                self.known.forget(volume.key);
                self.volume_is_over(volume).await;
            }
            Err(error) => self.note_unknown(volume, &error),
        }
    }

    /// Does something with each of these volumes: one after the other on the same shelf, but on
    /// many shelves at the same time. What is more urgent goes first, before each of them.
    pub(crate) async fn each_volume(&self, volumes: Vec<VolumeInfo>, work: impl AsyncFn(VolumeInfo)) {
        let mut by_shelf = BTreeMap::<ShelfId, Vec<VolumeInfo>>::new();
        for volume in volumes {
            by_shelf.entry(volume.key.shelf).or_default().push(volume);
        }
        let work = &work;
        let shelves = by_shelf.into_values().map(|volumes| async move {
            for volume in volumes {
                self.step().await;
                work(volume).await;
            }
        });
        stream::iter(shelves).buffer_unordered(SHELVES).collect::<()>().await;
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

    /// Asks again whether a volume is in a group, as whoever has listed the groups may have
    /// missed one.
    async fn volume_is_grouped(&self, volume: VolumeKey) -> Result<bool, Error> {
        let find = async || self.catalog.group_find(volume.shelf, volume.volume, Read::Fresh).await;
        Ok(self.again.call(find).await?.is_some())
    }

    /// Deletes a volume. Nothing in it was used when it was looked at twice.
    pub(crate) async fn volume_delete(&self, volume: &VolumeInfo) -> Result<(), Error> {
        // What refers to it may be lost
        self.guards_check(Instant::now()).await?;
        self.nodes.volume_delete(volume.key).await?;
        if let Some(volumes) = self.survey.borrow_mut().volumes.get_mut(&volume.key.shelf) {
            volumes.remove(&volume.key);
        }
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
            Some(Known::Unused { since, .. }) if since.elapsed() < self.options.delete_delay => return false,
            Some(Known::Used { at, .. }) if at.elapsed() < self.options.look_again => return false,
            Some(Known::Damaged { is_unused, .. }) => return is_unused,
            _ => {}
        }
        // It would only take time
        if !self.nodes.can_read(volume.key.shelf) {
            return false;
        }
        let began = Instant::now();
        if self.guards_check(began).await.is_err() {
            return false;
        }
        let first = match known {
            Some(Known::Unused { namespaces, .. }) => {
                // This look decides, so what was found a while ago isn't enough. If it fails, that
                // still counts after the last key
                _ = self.keys_check(began, Some(&namespaces)).await;
                Some(namespaces)
            }
            _ => {
                // Nobody knows yet whether it has data of users
                self.keys_watch().await;
                None
            }
        };
        self.count(|numbers| numbers.volumes_read += 1);
        let (mut usage, mut namespaces, mut is_left) = (Usage::default(), BTreeSet::new(), false);
        let mut chunks = pin!(self.all_chunks(volume.key));
        while let Some(chunk) = chunks.next().await {
            let (size, looked_up) = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    self.note_unknown(volume, &error);
                    return false;
                }
            };
            usage.all += size;
            namespaces.extend(looked_up.namespaces);
            is_left |= looked_up.is_left;
            if let Some(used) = looked_up.used {
                usage.chunks += 1;
                usage.bytes += size;
                usage.unique += size / used.chunk.offsets.len().max(1) as u64;
                usage.largest = usage.largest.max(size);
            }
        }
        // Only after the last key was read. If some are lost, it is looked at again later, as if it
        // was still read. The round tells about it
        if usage.chunks == 0 && !namespaces.is_empty() {
            is_left |= self.keys_check(began, Some(&namespaces)).await.is_err();
        }
        let now = Instant::now();
        if usage.chunks > 0 || is_left {
            self.known.set(volume.key, Known::Used { at: now, usage });
            return false;
        }
        if self.guards_check(began).await.is_err() {
            return false;
        }
        if first.is_some_and(|first| namespaces.is_subset(&first)) {
            return true;
        }
        self.known.set(volume.key, Known::Unused { since: now, namespaces });
        false
    }

    /// Notes that a volume must stay for now. If nobody can tell what is used in it, all of it
    /// counts as used.
    pub(crate) fn note_unknown(&self, volume: &VolumeInfo, error: &Error) {
        self.note_problem();
        match error {
            Error::Damaged { .. } => self.known.set(volume.key, Known::damaged()),
            // It may work already in the next round
            Error::Catalog(_) | Error::Cluster(_) | Error::Node(_) | Error::Away(_) | Error::Group(_) => {}
            // These say nothing about what is in it
            Error::NoRoom | Error::TooSlow | Error::SamePlace { .. } | Error::Leaving { .. } => {
                tracing::warn!(volume = %volume.key, %error, "what is used in a volume can't move for now");
                return;
            }
            _ => {
                let usage = Usage::unknown(volume.length);
                self.known.set(volume.key, Known::Used { at: Instant::now(), usage });
            }
        }
        tracing::warn!(volume = %volume.key, %error, "a volume stays, as nobody can tell what is used");
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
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

/// What was found out about a chunk in a volume.
#[derive(Debug, Default)]
pub(crate) struct LookedUp {
    /// The chunk if it is used there.
    pub(crate) used: Option<UsedChunk>,
    /// Whether its data has moved so lately that somebody may still read it there.
    is_left: bool,
    /// Where the keys are that were asked, if they are those of users.
    namespaces: BTreeSet<Uuid>,
}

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
        self.all_chunks(volume).filter_map(async |found| found.map(|(_, found)| found.used).transpose())
    }

    /// Like [`Self::used_chunks`], but returns something for the others, too. The number is
    /// about how much of the volume a chunk takes.
    pub(crate) fn all_chunks(&self, volume: VolumeKey) -> impl Stream<Item = Result<(u64, LookedUp), Error>> {
        let paced = self.nodes.chunk_list(volume).then(move |listed| async move {
            if let Ok(ListedChunk { length, owner, .. }) = &listed {
                // The node leaves out most of a large one
                self.nodes.take(volume.shelf, (*length).min(READ_AHEAD) + owner.len() as u64).await;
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
    pub(crate) async fn look_up(&self, volume: VolumeKey, listed: ListedChunk) -> Result<LookedUp, Error> {
        let owner = str::from_utf8(&listed.owner).ok().and_then(|owner| owner.parse::<ChunkOwner>().ok());
        let owner = owner.ok_or_else(|| Error::Unknown {
            volume,
            reason: format!("nobody knows whose the chunk at {} is", listed.offset),
        })?;
        let (at, mut namespaces) = (listed.offset, BTreeSet::new());
        let (found, is_left) = if owner.as_value().is_some() {
            let find = async || self.catalog.place_find(&owner, at, self.old_ms.get()).await;
            let (place, asked) = self.again.call(find).await?;
            let now = Instant::now();
            self.namespaces_seen.borrow_mut().extend(asked.iter().map(|namespace| (*namespace, now)));
            namespaces = asked;
            match place {
                Place::Used(chunk) => (Some(chunk), false),
                Place::Left => (None, true),
                Place::Unused => (None, false),
                Place::Unclear => {
                    let reason = format!("nobody can tell whether the chunk at {at} is needed");
                    return Err(Error::Unknown { volume, reason });
                }
            }
        } else {
            (self.again.call(async || self.catalog.chunk_find(&owner, at).await).await?, false)
        };
        let used = found.map(|chunk| UsedChunk { listed, owner, chunk });
        Ok(LookedUp { used, is_left, namespaces })
    }
}
