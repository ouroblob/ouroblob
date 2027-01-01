//! How groups are looked after: those that are not used any more are deleted, and those that
//! have lost a volume, or are hardly used, are written anew.

use std::cell::Cell;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::stream;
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
use crate::group_make::Restored;
use crate::group_make::Source;
use crate::group_make::Taken;
use crate::restore::Way;
use crate::spread::Layout;
use crate::survey::Known;
use crate::survey::Usage;
use crate::view::Others;
use crate::view::Presence;
use crate::view::node_pick;
use crate::walk::Aim;

/// How many groups are looked at at the same time.
const LOOKS: usize = 16;
/// How many chunks a small group has at most. One with very small chunks can't be larger.
const MAX_CHUNKS: u64 = 10_000;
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
    /// used, or are small, or have several volumes on one node, or too many in one zone if there
    /// can be better ones.
    /// Their chunks should go into new groups.
    pub(crate) async fn groups_look(&self, scheme: Option<Scheme>) -> VecDeque<Source> {
        let groups = self.survey.borrow().all_groups();
        let is_safe = scheme.is_some_and(|scheme| self.layout(scheme) == Layout::Safe);
        let looks = groups.iter().map(|group| async move {
            self.step().await;
            if !self.survey.borrow().groups.contains_key(&group.id)
                || self.group_tend(group).await
                || self.group_lost(group) > 0
                || self.has_damaged(group)
                || self.is_leaving(group)
            {
                return Vec::new();
            }

            let is_here = self.is_here(group);
            // A disk may have moved to a node with another volume of it
            let shelves = || group.volumes().map(|volume| volume.shelf);
            let view = self.view();
            let is_unsafe = is_safe && !view.zones.is_safe(shelves(), group.data.len());
            if is_here && (is_unsafe || view.share_node(shelves())) {
                let mut sources = self.group_sources(group, true);
                sources.iter_mut().for_each(|source| source.must_move = true);
                return sources;
            }

            // Whether it is old, and has so little that it should be part of a larger one
            let mut is_small = scheme.is_some() && is_here && self.is_old(group.created_ms);
            let (mut chunks, mut bytes) = (0, 0);
            for volume in &group.data {
                match self.known.get(key(volume)) {
                    Some(Known::Used { usage, .. }) => {
                        chunks += usage.chunks;
                        bytes += usage.unique;
                    }
                    Some(Known::Unused { .. }) => {}
                    _ => is_small = false,
                }
            }
            let full = self.options.group_volume * group.data.len() as u64;
            is_small &= bytes < full / 2 && chunks < MAX_CHUNKS;
            self.group_sources(group, is_small)
        });
        let sources = stream::iter(looks).buffer_unordered(LOOKS).collect::<Vec<_>>().await;
        sources.into_iter().flatten().collect()
    }

    /// Deletes a group if nothing in it was used for a while, and otherwise finds out more
    /// about it. Returns whether it is gone.
    pub(crate) async fn group_tend(&self, group: &GroupRecord) -> bool {
        // Nobody knows where the chunks of a young one will be used
        if !self.is_old(group.created_ms) {
            return false;
        }
        let states = self.group_states(group);
        let mut waiting = Vec::new();
        for (volume, state) in group.data.iter().zip(&states) {
            match (self.known.get(key(volume)), state) {
                (_, State::Away) => return false,
                (Some(Known::Damaged { is_unused: true, .. }), _) => {}
                // It can't be looked at again, and the group is all that could restore it. Only a
                // look at the whole catalog can tell whether somebody uses it by now
                (Some(Known::Unused { since, .. }), State::Lost) => {
                    let (unlisted_since, is_unused, is_lost) = (Some(since), false, true);
                    let known = Known::Damaged { unlisted_since, is_unused, is_lost };
                    self.known.set(key(volume), known);
                    waiting.push(None);
                }
                // Only a look at the whole catalog can tell
                (Some(Known::Damaged { .. }), State::Lost) => waiting.push(None),
                (_, State::Lost) => {
                    let (unlisted_since, is_unused, is_lost) = (None, false, true);
                    let known = Known::Damaged { unlisted_since, is_unused, is_lost };
                    self.known.set(key(volume), known);
                    waiting.push(None);
                }
                (Some(Known::Unused { since, .. }), State::Here(info))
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

        // Nothing in it was used for a while. If this stops early, the next time goes on
        let delete = async {
            for state in &states {
                match state {
                    State::Here(volume) => self.volume_delete(volume).await?,
                    // It may still come back
                    State::Away => return Ok(()),
                    // If it comes back after all, it is in no group, and goes away like others
                    State::Lost => {}
                }
            }
            self.guards_check(Instant::now()).await?;
            // Last, as nobody would know what belongs together
            self.catalog.group_delete(group.id).await?;
            {
                let mut survey = self.survey.borrow_mut();
                survey.groups.remove(&group.id);
                survey.grouped.retain(|_, id| *id != group.id);
            }
            self.count(|numbers| numbers.groups_freed += 1);
            tracing::debug!(group = %group.id, "deleted a group");
            Ok::<_, Error>(())
        };
        if let Err(error) = delete.await {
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

    fn group_states(&self, group: &GroupRecord) -> Vec<State> {
        let survey = self.survey.borrow();
        let state = |volume: &GroupVolume| {
            match (self.shelves.presence(volume.shelf), survey.volumes.get(&volume.shelf)) {
                (Presence::Lost, _) => State::Lost,
                // Those of a group are always closed, so one that isn't has lost its footer
                (Presence::Here, Some(volumes)) => {
                    match volumes.get(&key(volume)) {
                        // Another one has its number if the disk was put back to an older state
                        Some(found) if found.closed_ms.is_some() && found.length != volume.length => {
                            State::Lost
                        }
                        Some(found) if found.closed_ms.is_some() => State::Here(*found),
                        // A newer version has written it, and nobody here knows what it is
                        Some(found) if !found.is_abandoned => State::Away,
                        _ => State::Lost,
                    }
                }
                _ => State::Away,
            }
        };
        group.volumes().map(state).collect()
    }

    /// Whether all volumes of a group are there now.
    pub(crate) fn is_here(&self, group: &GroupRecord) -> bool {
        self.group_states(group).iter().all(|state| matches!(state, State::Here(_)))
    }

    /// Whether a volume of a group can't be read as a whole. Also one of which nothing is used
    /// is needed to restore the others.
    pub(crate) fn has_damaged(&self, group: &GroupRecord) -> bool {
        group.volumes().any(|volume| matches!(self.known.get(key(volume)), Some(Known::Damaged { .. })))
    }

    /// Whether a group can lose one more volume than those that are lost, or damaged.
    pub(crate) fn can_wait(&self, group: &GroupRecord) -> bool {
        let states = self.group_states(group).into_iter();
        let is_missing = |(volume, state): &(&GroupVolume, State)| {
            matches!(state, State::Lost) || matches!(self.known.get(key(volume)), Some(Known::Damaged { .. }))
        };
        group.volumes().zip(states).filter(is_missing).count() < group.parity.len()
    }

    /// Whether a volume of a group is on a shelf that should become empty.
    pub(crate) fn is_leaving(&self, group: &GroupRecord) -> bool {
        let view = self.view();
        group.volumes().any(|volume| view.leaving.contains_key(&volume.shelf))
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
            if usage.chunks == 0 {
                // It waits for those who may still read what has moved
                continue;
            }
            if matches!(state, State::Away) || self.is_saved(key) {
                continue;
            }
            let way = match self.known.get(key) {
                _ if is_lost => Some(Way::Others),
                Some(Known::Damaged { .. }) => Some(Way::Direct),
                _ => None,
            };
            let restored = way.map(|way| Restored { group: group.clone(), number, way });
            let Usage { unique: bytes, largest, .. } = usage;
            let (must_move, frees_space) = (false, false);
            sources.push(Source { volume: key, bytes, largest, restored, must_move, frees_space });
        }
        let is_little = all.is_little(self.options.max_used);
        sources.iter_mut().for_each(|source| source.frees_space = is_little);
        if is_wanted || is_little { sources } else { Vec::new() }
    }

    /// Whether all that is used in a volume that can't be read as a whole was moved a while
    /// ago. Nothing else would tell that.
    pub(crate) fn is_saved(&self, volume: VolumeKey) -> bool {
        self.saved.borrow().get(&volume).is_some_and(|at| at.elapsed() < self.options.look_again)
    }
}

fn key(volume: &GroupVolume) -> VolumeKey {
    VolumeKey { shelf: volume.shelf, volume: volume.volume }
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Writes anew what is used of the groups that have lost or damaged volumes, or some on
    /// shelves that should become empty, first of those with the fewest volumes left, or only of
    /// those that can't lose one more. If there are too few nodes for a new group, only the
    /// latter become copies, and all others wait. One that fails doesn't stop the others, and
    /// is tried again later and later. Returns whether it got to the end before more shelves
    /// were lost.
    pub(crate) async fn groups_rescue(&self, shelves: &BTreeSet<ShelfId>, only_last: bool) -> bool {
        let mut damaged = Vec::new();
        let groups = self.survey.borrow().all_groups();
        for group in &groups {
            let lost = self.group_lost(group);
            let least = if only_last { group.parity.len() } else { 1 };
            if lost >= least || (!only_last && (self.has_damaged(group) || self.is_leaving(group))) {
                damaged.push((lost, group.clone()));
            }
        }
        damaged.sort_by_key(|(lost, _)| Reverse(*lost));
        let (is_over, is_listing) = (Cell::new(false), Cell::new(false));
        let rescues = damaged.into_iter().map(async |(lost, group)| {
            let _slot = self.group_slots.take().await;
            self.pause().await;
            is_over.set(is_over.get() || self.are_more_lost(shelves));
            if is_over.get() {
                return;
            }
            let mut sources = self.group_sources(&group, true);
            // Without any, it only waits to be deleted
            if sources.is_empty() {
                return;
            }
            if !self.troubles.may_try(group.id, lost) {
                return self.note_problem();
            }

            // Moves what is used in these volumes. Returns whether that was all
            let rescue = async {
                let mut attempt = 1;
                loop {
                    let moves = async {
                        let mut left: VecDeque<_> = sources.iter().cloned().collect();
                        let scheme = self.scheme().await?;
                        let mut is_whole = true;
                        while !left.is_empty() {
                            let writer = scheme.and_then(|scheme| {
                                self.group_begin(scheme, self.limit_for(scheme, &left), false, false)
                            });
                            is_whole &= match writer {
                                Some(writer) => {
                                    self.group_make(writer, &mut left, &RefCell::default()).await?
                                }
                                // Copies would take twice the space, on fewer nodes
                                None if scheme.is_some() && self.can_wait(&group) => {
                                    return Err(Error::Waits);
                                }
                                None => {
                                    self.note_problem();
                                    tracing::warn!(
                                        "too few nodes for a new group, so its data is stored as copies"
                                    );
                                    self.sources_scatter(&mut left).await?
                                }
                            };
                        }
                        Ok::<_, Error>(is_whole)
                    };
                    match moves.await {
                        // It is another node the next time
                        Err(error) if attempt < ATTEMPTS && error.is_of_node() => {}
                        Ok(false) if attempt < ATTEMPTS => {
                            let was_read = |volume| {
                                sources.iter().any(|old| old.volume == volume && old.restored.is_none())
                            };
                            let left = self.group_sources(&group, true);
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
            };
            match rescue.await {
                Ok(true) => self.troubles.forget(group.id),
                // The look at all copies tells how many there are. It costs nothing to try again
                Err(Error::Waits) => tracing::debug!(group = %group.id, lost, "a group waits for a node"),
                failed => {
                    self.troubles.note(group.id, lost, self.options.repair_interval);
                    self.note_problem();
                    let error = failed.err();
                    tracing::error!(group = %group.id, lost, ?error, "can't save all that a group has");
                }
            }
            self.group_tend(&group).await;
            // Another look at the whole catalog can tell that a damaged volume isn't used. Or no
            // old group could go before all are rescued, for which there may be no room
            let is_damaged = |volume: &VolumeKey| {
                matches!(self.known.get(*volume), Some(Known::Damaged { is_unused: false, .. }))
            };
            if !only_last
                && !is_listing.get()
                && self.listed.get().is_none_or(|at| at.elapsed() >= self.options.delete_delay)
                && self.known.damaged().iter().any(is_damaged)
            {
                is_listing.set(true);
                if let Err(error) = self.walk(Aim::List, shelves).await {
                    self.note_problem();
                    tracing::warn!(%error, "can't look at all records");
                }
                is_listing.set(false);
            }
        });
        stream::iter(rescues).buffer_unordered(self.group_slots.count).collect::<()>().await;
        !is_over.get()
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
            let _slot = self.group_slots.take().await;
            if self.troubles.may_try(group.id, lost) && !self.sources_scatter(&mut [source].into()).await? {
                self.troubles.note(group.id, lost, self.options.repair_interval);
            }
        }
        Ok(())
    }

    /// Writes the used chunks of these volumes, which are in groups, as copies: as many as the
    /// bucket wants, or as it takes to survive what a whole group does. A chunk stays in its
    /// group if that can lose more now than the copies. Returns whether all were written.
    pub(crate) async fn sources_scatter(&self, sources: &mut VecDeque<Source>) -> Result<bool, Error> {
        let buckets = self.all_buckets().await?.found.into_iter();
        let replicas: HashMap<_, _> =
            buckets.map(|(_, bucket)| (bucket.id, bucket.replicas as usize)).collect();
        let mut are_whole = true;
        while let Some(source) = sources.pop_front() {
            let (by_all, replicas) = (RefCell::default(), &replicas);
            let taken = Taken { by_all: &by_all, here: RefCell::default() };
            let copies = self.source_chunks(&source, &taken).map(|chunk| async move {
                let (UsedChunk { listed, owner, chunk }, data) = chunk?;
                self.pause().await;
                let group = self.survey.borrow().group_of(listed.offset.into()).ok_or(Error::NoCopy)?;
                // A part doesn't tell its bucket. If it needs more, they are made later
                let wanted = owner.bucket().and_then(|bucket| replicas.get(&bucket)).copied();
                let wanted = wanted.unwrap_or_default().max(group.parity.len() + 1);
                // More than the volumes that the group can lose now
                let is_enough =
                    |copies: usize| copies > group.parity.len().saturating_sub(self.group_lost(&group));
                let (good, mut places) = (self.good_nodes(), Others::default());
                while places.nodes.len() < wanted
                    && let Some(node) = node_pick(&good, &places, chunk.length, &self.nodes.rates)
                {
                    places.add(&good, node);
                }
                if !is_enough(places.nodes.len()) {
                    return Err(Error::NoRoom);
                }

                let started = Stopwatch::start();
                let nowhere = Others::default();
                let offsets = self.copies_write((listed.owner, data), wanted, nowhere, Vec::new()).await;
                self.check_is_new(started)?;
                // A node may have failed, or a volume that was away may be back
                if !is_enough(offsets.len()) {
                    return Err(Error::NoRoom);
                }
                // If it isn't so, the chunk was deleted or changed
                let replace = async || {
                    self.catalog
                        .chunk_replace(&owner, &chunk.offsets, &offsets, started, self.options.max_write_time)
                        .await
                };
                if self.again.call(replace).await? {
                    self.count(|numbers| numbers.copies_made += offsets.len() as u64);
                }
                Ok(())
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
}

/// The longest time until a group is tried again.
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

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
