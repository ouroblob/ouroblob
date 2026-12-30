//! How groups are looked after: those that are not used any more are deleted, and those that
//! have lost a volume, or are hardly used, are written anew.

use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use futures_util::StreamExt;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::GroupVolume;
use ouroblob_group::Scheme;
use ouroblob_meta::Cluster;
use ouroblob_meta::GROUP_DATA;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::free::UsedChunk;
use crate::group_make::ATTEMPTS;
use crate::group_make::Moves;
use crate::group_source::Restored;
use crate::group_source::Source;
use crate::group_source::Taken;
use crate::restored::Way;
use crate::survey::Known;
use crate::survey::Usage;
use crate::view::Presence;
use crate::view::node_pick;
use crate::walk::Aim;

/// The length of a volume without chunks.
const EMPTY: u64 = 8192;

/// How a volume of a group is.
#[derive(Clone, Copy, Debug)]
enum State {
    Here(VolumeInfo),
    /// Nobody can tell now.
    Away,
    Lost,
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Deletes the groups that nothing uses, and returns the volumes of those that are hardly
    /// used, or are small if that `can_grow`. Their chunks should go into new groups.
    pub(crate) async fn groups_look(&self, can_grow: bool) -> VecDeque<Source> {
        let mut sources = VecDeque::new();
        let groups = self.survey.borrow().all_groups();
        for group in &groups {
            self.step().await;
            if !self.survey.borrow().groups.contains_key(&group.id) {
                continue;
            }
            if !self.group_tend(group).await && self.group_lost(group) == 0 && !self.has_damaged(group) {
                let is_wanted = can_grow && self.is_small(group);
                sources.extend(self.group_sources(group, is_wanted));
            }
        }
        sources
    }

    /// Deletes a group if nothing in it was used for a while, and otherwise finds out more
    /// about it. Returns whether it is gone.
    pub(crate) async fn group_tend(&self, group: &GroupRecord) -> bool {
        let states = self.group_states(group);
        if !self.group_is_over(group, &states).await {
            return false;
        }
        if let Err(error) = self.group_free(group, &states).await {
            self.note_problem();
            tracing::warn!(group = %group.id, %error, "can't delete a group");
            group.data.iter().for_each(|volume| self.known.put_off(key(volume)));
        }
        true
    }

    /// Returns how many volumes of a group are lost.
    pub(crate) fn group_lost(&self, group: &GroupRecord) -> usize {
        self.group_states(group).iter().filter(|state| matches!(state, State::Lost)).count()
    }

    /// Returns how many volumes a group can still lose until data is lost.
    pub(crate) fn group_spare(&self, group: &GroupRecord) -> usize {
        group.parity.len().saturating_sub(self.group_lost(group))
    }

    fn group_states(&self, group: &GroupRecord) -> Vec<State> {
        group.volumes().map(|volume| self.volume_state(volume)).collect()
    }

    /// Whether a volume of a group can't be read as a whole. Also one of which nothing is used
    /// is needed to restore the others.
    pub(crate) fn has_damaged(&self, group: &GroupRecord) -> bool {
        group.volumes().any(|volume| matches!(self.known.get(key(volume)), Some(Known::Damaged { .. })))
    }

    fn volume_state(&self, volume: &GroupVolume) -> State {
        let key = key(volume);
        match (self.shelves.presence(volume.shelf), self.survey.borrow().volumes.get(&volume.shelf)) {
            (Presence::Lost, _) => State::Lost,
            // Those of a group are always closed, so one that isn't has lost its footer
            (Presence::Here, Some(volumes)) => {
                let volume = volumes.get(&key).filter(|volume| volume.closed_ms.is_some());
                volume.map_or(State::Lost, |volume| State::Here(*volume))
            }
            _ => State::Away,
        }
    }

    /// Finds out whether nothing in an old group was used for a while.
    async fn group_is_over(&self, group: &GroupRecord, states: &[State]) -> bool {
        // Nobody knows where the chunks of a young one will be used
        if !self.is_old(group.created_ms) {
            return false;
        }
        let mut waiting = Vec::new();
        for (volume, state) in group.data.iter().zip(states) {
            match (self.known.get(key(volume)), state) {
                (_, State::Away) => return false,
                (Some(Known::Damaged { is_unused: true, .. }), _) => {}
                // It is gone since nothing in it was used
                (Some(Known::Unused { since }), State::Lost)
                    if since.elapsed() >= self.options.delete_delay => {}
                (Some(Known::Unused { .. }), State::Lost) => waiting.push(None),
                // Only a look at the whole catalog can tell
                (Some(Known::Damaged { .. }), State::Lost) => waiting.push(None),
                (_, State::Lost) => {
                    self.known.set(key(volume), Known::damaged());
                    waiting.push(None);
                }
                (Some(Known::Unused { since }), State::Here(info))
                    if since.elapsed() >= self.options.delete_delay =>
                {
                    waiting.push(Some(info));
                }
                (Some(Known::Unused { .. }), State::Here(_)) => waiting.push(None),
                (_, State::Here(info)) => {
                    self.volume_is_over(info).await;
                    waiting.push(None);
                }
            }
        }
        // All are looked at for the second time only once that can be the last one
        let Some(waiting) = waiting.into_iter().collect::<Option<Vec<_>>>() else { return false };
        for volume in waiting {
            if !self.volume_is_over(volume).await {
                return false;
            }
        }
        true
    }

    /// Deletes a group with its volumes. If it stops early, the next time goes on.
    async fn group_free(&self, group: &GroupRecord, states: &[State]) -> Result<(), Error> {
        for state in states {
            match state {
                State::Here(volume) => self.volume_delete(volume).await?,
                // It may still come back
                State::Away => return Ok(()),
                // If it comes back after all, it is in no group, and goes away like others
                State::Lost => {}
            }
        }
        // Last, as nobody would know what belongs together
        self.catalog.group_delete(group.id).await?;
        self.survey.borrow_mut().group_forget(group.id);
        self.count(|numbers| numbers.groups_freed += 1);
        tracing::debug!(group = %group.id, "deleted a group");
        Ok(())
    }

    /// Returns the volumes that have something to save, if that is wanted, or there is little.
    pub(crate) fn group_sources(&self, group: &GroupRecord, is_wanted: bool) -> Vec<Source> {
        let states = self.group_states(group);
        let mut sources = Vec::new();
        let mut all = Usage::default();
        // One that is away for a moment is no reason to write the others anew
        if !is_wanted && states.iter().any(|state| matches!(state, State::Away)) {
            return sources;
        }
        for (number, (volume, state)) in group.data.iter().zip(states).enumerate() {
            let key = key(volume);
            let is_lost = matches!(state, State::Lost);
            let usage = match self.known.get(key) {
                Some(Known::Used { usage, .. }) if !is_lost => usage,
                Some(Known::Unused { .. } | Known::Damaged { is_unused: true, .. }) => {
                    all.all += volume.length.saturating_sub(EMPTY);
                    continue;
                }
                // It was done a while ago, or it is too young to look at
                _ => Usage::unknown(volume.length),
            };
            all.bytes += usage.bytes;
            all.all += usage.all;
            if matches!(state, State::Away) || self.is_saved(key) {
                continue;
            }
            let way = match self.known.get(key) {
                _ if is_lost => Some(Way::Others),
                Some(Known::Damaged { .. }) => Some(Way::Direct),
                _ => None,
            };
            let restored = way.map(|way| Restored { group: group.clone(), number, way });
            sources.push(Source { volume: key, bytes: usage.unique, largest: usage.largest, restored });
        }
        if is_wanted || all.is_little(self.options.max_used) { sources } else { Vec::new() }
    }

    /// Whether an old group has so little that it should be part of a larger one.
    fn is_small(&self, group: &GroupRecord) -> bool {
        // Those with very small chunks can't be larger
        const MAX_CHUNKS: u64 = 10_000;
        if self.group_states(group).iter().any(|state| !matches!(state, State::Here(_))) {
            return false;
        }
        let (mut chunks, mut bytes) = (0, 0);
        for volume in &group.data {
            match self.known.get(key(volume)) {
                Some(Known::Used { usage, .. }) => {
                    chunks += usage.chunks;
                    bytes += usage.unique;
                }
                Some(Known::Unused { .. }) => {}
                _ => return false,
            }
        }
        let full = self.options.group_volume * group.data.len() as u64;
        self.is_old(group.created_ms) && bytes < full / 2 && chunks < MAX_CHUNKS
    }

    /// Whether all that is used in a volume that can't be read as a whole was moved a while
    /// ago. Nothing else would tell that.
    pub(crate) fn is_saved(&self, volume: VolumeKey) -> bool {
        self.saved.borrow().get(&volume).is_some_and(|at| at.elapsed() < self.options.look_again)
    }

    pub(crate) fn note_saved(&self, volume: VolumeKey) {
        let mut saved = self.saved.borrow_mut();
        saved.retain(|_, at| at.elapsed() < self.options.look_again);
        saved.insert(volume, Instant::now());
    }
}

fn key(volume: &GroupVolume) -> VolumeKey {
    VolumeKey { shelf: volume.shelf, volume: volume.volume }
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Writes anew what is used of the groups that have lost or damaged volumes, first of
    /// those with the fewest volumes left, or only of those that can't lose one more. One
    /// that fails doesn't stop the others, and is tried again later and later. Returns
    /// whether it got to the end before more shelves were lost.
    pub(crate) async fn groups_rescue(&self, shelves: &BTreeSet<ShelfId>, only_last: bool) -> bool {
        let mut damaged = Vec::new();
        let groups = self.survey.borrow().all_groups();
        for group in &groups {
            let lost = self.group_lost(group);
            let least = if only_last { group.parity.len() } else { 1 };
            if lost >= least || (!only_last && self.has_damaged(group)) {
                damaged.push((lost, group.clone()));
            }
        }
        damaged.sort_by_key(|(lost, _)| Reverse(*lost));
        for (lost, group) in damaged {
            self.pause().await;
            if self.are_more_lost(shelves) {
                return false;
            }
            let sources = self.group_sources(&group, true);
            // Without any, it only waits to be deleted
            if sources.is_empty() {
                continue;
            }
            if !self.troubles.may_try(group.id, lost) {
                self.note_problem();
                continue;
            }
            match self.group_rescue(&group, sources).await {
                Ok(true) => self.troubles.forget(group.id),
                failed => {
                    self.troubles.note(group.id, lost, self.options.repair_interval);
                    self.note_problem();
                    let error = failed.err();
                    tracing::error!(group = %group.id, lost, ?error, "can't save all that a group has");
                }
            }
            self.group_tend(&group).await;
            // Or no old group could go before all are rescued, for which there may be no room
            if !only_last
                && self.is_list_due()
                && let Err(error) = self.walk(Aim::List, shelves).await
            {
                self.note_problem();
                tracing::warn!(%error, "can't look at all records");
            }
        }
        true
    }

    /// Moves what is used in these volumes of a group. Returns whether that was all.
    async fn group_rescue(&self, group: &GroupRecord, mut sources: Vec<Source>) -> Result<bool, Error> {
        let mut attempt = 1;
        loop {
            match self.sources_move(sources.iter().cloned().collect()).await {
                // It is another node the next time
                Err(error) if attempt < ATTEMPTS && error.is_of_node() => {}
                Ok(false) if attempt < ATTEMPTS => {
                    let was_read =
                        |volume| sources.iter().any(|old| old.volume == volume && old.restored.is_none());
                    let left = self.group_sources(group, true);
                    if !left.iter().any(|new| new.restored.is_some() && was_read(new.volume)) {
                        return Ok(false);
                    }
                    // One that was read as usual has turned out to be damaged
                    sources = left;
                }
                result => return result,
            }
            attempt += 1;
        }
    }

    async fn sources_move(&self, mut sources: VecDeque<Source>) -> Result<bool, Error> {
        let scheme = self.scheme().await?;
        let mut is_whole = true;
        while !sources.is_empty() {
            let writer = scheme.and_then(|scheme| self.group_begin(scheme, self.limit_for(scheme, &sources)));
            is_whole &= match writer {
                Some(writer) => self.group_make(writer, &mut sources).await?,
                None => {
                    self.note_problem();
                    tracing::warn!("too few nodes for a new group, so its data is stored as copies");
                    self.sources_scatter(&mut sources).await?
                }
            };
        }
        Ok(is_whole)
    }

    /// Returns what the config says about groups, if there should be any.
    pub(crate) async fn scheme(&self) -> Result<Option<Scheme>, Error> {
        let data = self.cluster.config_get(GROUP_DATA).await.map_err(Error::Cluster)?;
        let parity = self.cluster.config_get(GROUP_PARITY).await.map_err(Error::Cluster)?;
        if parity == 0 {
            return Ok(None);
        }
        Ok(Some(Scheme::new(data.get() as usize, parity as usize)?))
    }
}

/// How many chunks are written at the same time.
const WRITES: usize = 8;

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Writes what is used of groups as copies, one volume after the other. A group whose
    /// chunks can't all leave it is tried again later and later.
    pub(crate) async fn groups_scatter(&self, sources: VecDeque<Source>) -> Result<(), Error> {
        for source in sources {
            self.step().await;
            let Some(group) = self.survey.borrow().group_of(source.volume) else { continue };
            let lost = self.group_lost(&group);
            if self.troubles.may_try(group.id, lost) && !self.sources_scatter(&mut [source].into()).await? {
                self.troubles.note(group.id, lost, self.options.repair_interval);
            }
        }
        Ok(())
    }

    /// Writes the used chunks of these volumes as copies. Returns whether these were all.
    pub(crate) async fn sources_scatter(&self, sources: &mut VecDeque<Source>) -> Result<bool, Error> {
        let buckets = self.again.call(async || self.catalog.bucket_list().await).await?.into_iter();
        let replicas: HashMap<_, _> =
            buckets.map(|(_, bucket)| (bucket.id, bucket.replicas as usize)).collect();
        let mut are_whole = true;
        while let Some(source) = sources.pop_front() {
            let (taken, replicas) = (Taken::default(), &replicas);
            let copies = self.source_chunks(&source, &taken).map(|chunk| async move {
                let (used, data) = chunk?;
                // A part doesn't tell its bucket. If it needs more, they are made later
                let wanted = used.owner.bucket().and_then(|bucket| replicas.get(&bucket)).copied();
                self.chunk_scatter(used, data, wanted.unwrap_or(1)).await
            });
            let mut copies = pin!(copies.buffer_unordered(WRITES));
            let mut moves = Moves::default();
            while let Some(result) = copies.next().await {
                if let Err(error) = result {
                    self.note_unmoved(source.volume, &error, &mut moves);
                }
            }
            self.source_done(&source, moves).await;
            are_whole &= moves.is_whole;
        }
        Ok(are_whole)
    }

    /// Writes copies of a chunk that is in a group: as many as wanted, or as it takes to
    /// survive what a whole group does. It stays in its group if that can lose more now than
    /// the copies.
    async fn chunk_scatter(&self, used: UsedChunk, data: Bytes, wanted: usize) -> Result<(), Error> {
        self.pause().await;
        let UsedChunk { listed, owner, chunk } = used;
        let group = self.survey.borrow().group_of(listed.offset.into()).ok_or(Error::NoCopy)?;
        let wanted = wanted.max(group.parity.len() + 1);
        let (good, mut nodes) = (self.good_nodes(), Vec::new());
        while nodes.len() < wanted
            && let Some(node) = node_pick(&good, &nodes, None, chunk.length)
        {
            nodes.push(node);
        }
        let is_enough = |copies: usize| copies > self.group_spare(&group);
        if !is_enough(nodes.len()) {
            return Err(Error::NoRoom);
        }
        let started = Stopwatch::start();
        let offsets = self.copies_write((listed.owner, data), wanted, (Vec::new(), None), Vec::new()).await;
        self.check_is_new(started)?;
        // A node may have failed, or a volume that was away may be back
        if !is_enough(offsets.len()) {
            return Err(Error::NoRoom);
        }
        // If it isn't so, the chunk was deleted or changed
        if self
            .again
            .call(async || self.catalog.chunk_replace(&owner, &chunk.offsets, &offsets).await)
            .await?
        {
            self.count(|numbers| numbers.copies_made += offsets.len() as u64);
        }
        Ok(())
    }
}

/// The longest time until a group is tried again.
const MAX_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

/// The groups that could not be saved as a whole, and when to try each of them again.
#[derive(Debug, Default)]
pub(crate) struct Troubles(RefCell<HashMap<Uuid, Trouble>>);

#[derive(Clone, Copy, Debug)]
struct Trouble {
    /// How many volumes were lost.
    lost: usize,
    /// How long to wait after the last try.
    wait: Duration,
    at: Instant,
}

impl Troubles {
    /// Whether it makes sense to try again, as some time has passed or a volume is back.
    pub(crate) fn may_try(&self, group: Uuid, lost: usize) -> bool {
        let troubles = self.0.borrow();
        troubles.get(&group).is_none_or(|trouble| lost < trouble.lost || trouble.at.elapsed() >= trouble.wait)
    }

    /// Notes that a try has failed. The next one waits for `first`, and then each time twice
    /// as long as before.
    pub(crate) fn note(&self, group: Uuid, lost: usize, first: Duration) {
        let mut troubles = self.0.borrow_mut();
        let last = troubles.get(&group).filter(|trouble| lost >= trouble.lost);
        let wait = last.map_or(first, |last| last.wait * 2).min(MAX_WAIT);
        troubles.insert(group, Trouble { lost, wait, at: Instant::now() });
    }

    pub(crate) fn forget(&self, group: Uuid) {
        self.0.borrow_mut().remove(&group);
    }
}
