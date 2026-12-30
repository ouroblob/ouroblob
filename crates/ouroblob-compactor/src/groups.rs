//! How groups are looked after: those that are not used any more are deleted, and those
//! that have lost a volume, or are hardly used, are written anew.

use std::collections::VecDeque;
use std::time::Instant;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::GroupVolume;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::group_source::Restored;
use crate::group_source::Source;
use crate::known::Known;
use crate::known::Usage;
use crate::presence::Presence;
use crate::restored::Way;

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

    /// Whether a volume of a group can't be read as a whole, but may have something that is
    /// used, or restore it.
    pub(crate) fn has_damaged(&self, group: &GroupRecord) -> bool {
        let known = |volume| self.known.get(key(volume));
        let is_damaged = |volume| matches!(known(volume), Some(Known::Damaged { is_unused: false, .. }));
        // The catalog never lists parity
        let has_none = |volume| matches!(known(volume), Some(Known::Damaged { .. }));
        group.data.iter().any(is_damaged) || group.parity.iter().any(has_none)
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
