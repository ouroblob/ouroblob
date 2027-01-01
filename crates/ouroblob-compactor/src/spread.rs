//! How data moves that is placed badly: to other zones, if it was written while a zone was away
//! or before the nodes had zones, and to emptier disks, such as those of new nodes.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::iter;
use std::rc::Rc;
use std::time::Instant;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::GroupVolume;
use ouroblob_group::Scheme;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::Node;
use ouroblob_meta::ShelfStatus;
use ouroblob_meta::now_ms;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::survey::Known;
use crate::view::Others;
use crate::view::Presence;
use crate::view::has_room;
use crate::view::node_pick;

/// How many chunks are remembered at most. The next look at all finds the others.
pub(crate) const MAX_MISPLACED: usize = 50_000;
/// How many are moved at the same time.
const MOVES: usize = 8;

/// Which groups the zones allow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Layout {
    /// Any, spread as evenly as possible. Copies wouldn't outlive the loss of a zone either.
    Any,
    /// Those that outlive the loss of a zone, for which there are enough zones and nodes.
    Safe,
    /// None, as no group would outlive what copies do.
    Copies,
}

/// How many moves are planned at once. The next round sees what they have done.
const MAX_PLANNED: usize = 128;
/// How many volumes or groups of a shelf are compared for the next move.
const COMPARED: usize = 16;

/// A chunk with several copies on one node, or with too many in one zone.
#[derive(Clone, Debug)]
pub(crate) struct Misplaced {
    pub(crate) owner: ChunkOwner,
    pub(crate) chunk: Chunk,
    /// The time of its record.
    pub(crate) written_ms: u64,
    /// Whether some were on one node. Those go first, as a single node can take them along.
    pub(crate) is_sharing: bool,
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Returns which new groups there can be, so that old data is as safe in them as it was.
    /// Zones and nodes that are away count, too, unless they have been for so long that nobody
    /// can expect them back.
    pub(crate) fn layout(&self, scheme: Scheme) -> Layout {
        let view = self.view();
        let mut zones = BTreeMap::<&str, usize>::new();
        for node in view.nodes.iter().filter(|node| !node.record.replica_address.is_empty()) {
            let mut shelves = view.shelves.iter().filter(|(_, owner)| **owner == node.id);
            if shelves.any(|(shelf, _)| !view.leaving.contains_key(shelf)) {
                *zones.entry(&node.record.zone).or_default() += 1;
            }
        }
        for (shelf, zone) in view.zones.iter() {
            if self.shelves.presence(shelf) != Presence::Here
                && !self.shelves.is_away_for(shelf, self.options.min_age)
                && !view.leaving.contains_key(&shelf)
            {
                *zones.entry(zone).or_default() += 1;
            }
        }
        let most = scheme.volumes() - scheme.data();
        let places: usize = zones.values().map(|nodes| *nodes.min(&most)).sum();
        // With too few nodes, there are no groups anyway
        let has_nodes = zones.values().sum::<usize>() >= scheme.volumes();
        match zones.len() {
            _ if places >= scheme.volumes() => Layout::Safe,
            2.. if has_nodes && self.options.zone_safe_groups => Layout::Copies,
            _ => Layout::Any,
        }
    }

    /// Moves copies away from nodes with another one of the same chunk, which happens if a disk
    /// moves to another node, and out of the zones that have too many. It stops after a while, as
    /// other work waits, and goes on in the next round.
    pub(crate) async fn copies_spread(&self) {
        let start = Instant::now();
        // It begins with the last
        self.misplaced.borrow_mut().sort_by_key(|misplaced| misplaced.is_sharing);
        let next = || {
            let has_time = start.elapsed() < self.options.interval;
            has_time.then(|| self.misplaced.borrow_mut().pop()).flatten()
        };
        let moves = iter::from_fn(next).map(|Misplaced { owner, mut chunk, written_ms, .. }| async move {
            loop {
                self.step().await;
                let _slot = self.chunk_slots.take().await;
                let view = self.view();
                if chunk.offsets.iter().any(|offset| {
                    view.zones.get(offset.shelf).is_none()
                        || !self.is_good(offset, written_ms)
                        || self.survey.borrow().is_grouped((*offset).into())
                }) {
                    return Ok(());
                }
                let all = self.places_of(&chunk.offsets);
                let crowd =
                    |offset: &Offset| view.zones.get(offset.shelf).map_or(0, |zone| all.count_in(zone));
                let others_of = |from: Offset| -> Vec<_> {
                    chunk.offsets.iter().copied().filter(|other| *other != from).collect()
                };
                // One that is on a node with another one, to a zone with at most as many others as
                // where it is. If there is none, from the zone with the most to one with at least two
                // less
                let shares = |offset: &&Offset| {
                    let node = view.shelves.get(&offset.shelf);
                    let mut others = others_of(**offset).into_iter();
                    node.is_some() && others.any(|other| view.shelves.get(&other.shelf) == node)
                };
                let sharing = chunk.offsets.iter().filter(shares).copied().max_by_key(crowd);
                let from = sharing.or_else(|| chunk.offsets.iter().copied().max_by_key(crowd));
                let Some(from) = from else { return Ok(()) };
                let places = if sharing.is_some() {
                    let others = self.places_of(&others_of(from));
                    let most = view.zones.get(from.shelf).map(|zone| others.count_in(zone));
                    Others { most, ..others }
                } else {
                    let Some(most) = crowd(&from).checked_sub(2) else { return Ok(()) };
                    Others { most: Some(most), ..all }
                };
                // Without another node, it stays as it is until the next look at all
                if node_pick(&self.good_nodes(), &places, chunk.length, &self.nodes.rates).is_none() {
                    return Ok(());
                }

                let data = self.chunk_fetch(&chunk).await?;
                let started = Stopwatch::start();
                let name = Bytes::copy_from_slice(owner.as_str().as_bytes());
                let written = self.copies_write((name, data), 1, places, chunk.offsets.clone()).await;
                let to = *written.first().ok_or(Error::NoRoom)?;
                self.check_is_new(started)?;
                // Disks may have moved meanwhile, also back to where they were
                let others = others_of(from);
                self.place_check(to, &others).await?;
                if sharing.is_some() && self.place_check(from, &others).await.is_ok() {
                    return Ok(());
                }
                let new = |offset: &Offset| if *offset == from { to } else { *offset };
                let moved: Vec<_> = chunk.offsets.iter().map(new).collect();
                // If it isn't so, the chunk was deleted or changed
                let replace = async || {
                    self.catalog
                        .chunk_replace(&owner, &chunk.offsets, &moved, started, self.options.max_write_time)
                        .await
                };
                if !self.again.call(replace).await? {
                    return Ok(());
                }
                self.count(|numbers| numbers.bytes_moved += chunk.length);
                chunk.offsets = moved;
            }
        });
        let log = async |moved: Result<(), Error>| {
            if let Err(error) = moved {
                self.note_problem();
                tracing::warn!(%error, "can't move a copy to a better place");
            }
        };
        stream::iter(moves).buffer_unordered(MOVES).for_each(log).await;
    }
}

/// How much of a shelf is used by what records list. What was moved off it comes back only days
/// later, so that the free space says nothing.
#[derive(Clone, Debug, PartialEq)]
struct Level {
    node: NodeId,
    zone: String,
    used: u64,
    size: u64,
    /// Whether it can take data.
    is_open: bool,
}

impl Level {
    /// Returns which part of it is used, from 0 to 1.
    fn part(&self) -> f64 {
        self.used as f64 / self.size as f64
    }
}

/// What can only move as a whole: a volume with copies, or a group.
#[derive(Clone, Debug)]
enum Unit {
    Volume(VolumeInfo),
    Group(Rc<GroupRecord>),
}

/// A unit that moves: which one, and the shelves that its volumes leave, each with the one that
/// takes its place.
type Move = (usize, Vec<(ShelfId, ShelfId)>);

/// Plans which units move from the fullest shelves to the emptiest, as long as they differ by more
/// than `most`, a part of their size. Each unit is given as its volumes: their shelves and what they
/// take there.
///
/// Each move counts as done for the next one, and none makes a shelf fuller than the one that it
/// comes from. So nothing ever moves back. No volume comes to a node with another one of the same
/// unit, or to a zone with more of them.
fn plan(mut levels: BTreeMap<ShelfId, Level>, units: &[Vec<(ShelfId, u64)>], most: f64) -> Vec<Move> {
    let mut on_shelf = BTreeMap::<ShelfId, Vec<usize>>::new();
    for (index, unit) in units.iter().enumerate() {
        unit.iter().for_each(|(shelf, _)| on_shelf.entry(*shelf).or_default().push(index));
    }
    let (mut moves, mut is_planned) = (Vec::<Move>::new(), vec![false; units.len()]);
    // The shelves that nothing more can leave
    let mut stuck = BTreeSet::new();
    while moves.len() < MAX_PLANNED {
        let open = levels.values().filter(|level| level.is_open);
        let Some(least) = open.map(Level::part).min_by(f64::total_cmp) else { break };
        let fullest = levels.iter().filter(|(shelf, _)| !stuck.contains(*shelf));
        let fullest = fullest.map(|(shelf, level)| (*shelf, level.part()));
        let Some((from, part)) = fullest.max_by(|(_, a), (_, b)| a.total_cmp(b)) else { break };
        if part - least <= most {
            break;
        }

        // Of some, the one of which most volumes get to better places, as a group is written anew
        // as a whole
        let mut best = Vec::new();
        let mut moved = 0;
        let left = on_shelf.get(&from).into_iter().flatten().filter(|unit| !is_planned[**unit]);
        for unit in left.take(COMPARED) {
            let volumes = &units[*unit];
            let mut places: Vec<_> = volumes.iter().map(|(shelf, _)| *shelf).collect();
            let mut order: Vec<_> = (0..places.len()).collect();
            order.sort_by(|a, b| levels[&places[*b]].part().total_cmp(&levels[&places[*a]].part()));
            let mut replaced = Vec::new();
            for index in order {
                let (shelf, bytes) = volumes[index];
                let level = &levels[&shelf];
                let others: Vec<_> = (0..places.len())
                    .filter(|other| *other != index)
                    .map(|other| &levels[&places[other]])
                    .collect();
                let crowd = |zone: &str| others.iter().filter(|other| other.zone == zone).count();
                let is_better = |new: &Level| {
                    let left = level.used.saturating_sub(bytes) as f64 / level.size as f64;
                    let filled = (new.used + bytes) as f64 / new.size as f64;
                    new.is_open
                        && level.part() - new.part() > most
                        && left >= filled
                        && others.iter().all(|other| other.node != new.node)
                        && crowd(&new.zone) <= crowd(&level.zone)
                };
                let better = levels.iter().filter(|(_, new)| is_better(new));
                if let Some((to, _)) = better.min_by(|(_, a), (_, b)| a.part().total_cmp(&b.part())) {
                    places[index] = *to;
                    replaced.push((shelf, *to));
                }
            }
            if replaced.iter().any(|(old, _)| *old == from) && replaced.len() > best.len() {
                (best, moved) = (replaced, *unit);
            }
        }
        if best.is_empty() {
            stuck.insert(from);
            continue;
        }
        for (old, new) in &best {
            let bytes = units[moved].iter().find(|(shelf, _)| shelf == old).map_or(0, |(_, bytes)| *bytes);
            levels.entry(*old).and_modify(|level| level.used = level.used.saturating_sub(bytes));
            levels.entry(*new).and_modify(|level| level.used += bytes);
        }
        is_planned[moved] = true;
        moves.push((moved, best));
    }
    moves
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Moves whole volumes and groups from the fullest disks to the emptiest. It stops after a
    /// while, as other work waits, and goes on in the next round.
    pub(crate) async fn disks_level(&self, scheme: Option<Scheme>) {
        let (start, most) = (Instant::now(), self.options.max_difference);
        let view = self.view();
        let find = async {
            let records = self.cluster.shelf_records().await?;
            let disks = records.found.into_iter().map(|(record, _)| (record.id, record.shelf.disk));
            // Its size in the record is that of the day when it was first seen
            let stats = self.cluster.shelf_stats_list().await?;
            Ok::<_, ouroblob_meta::Error>((disks.collect(), stats.into_iter().collect()))
        };
        let (disks, stats): (BTreeMap<_, _>, BTreeMap<_, _>) = match find.await {
            Ok(found) => found,
            Err(error) => {
                self.note_problem();
                tracing::warn!(%error, "can't find out how large the disks are");
                return;
            }
        };
        self.missed.borrow_mut().retain(|_, at| at.elapsed() < self.options.look_again);
        let is_unused = |volume: VolumeKey| {
            matches!(
                self.known.get(volume),
                Some(Known::Unused { .. } | Known::Damaged { is_unused: true, .. })
            )
        };
        // A node with solid state disks writes to others only once those are full, so what is sent
        // there never gets to them
        let has_ssd = |node: NodeId| {
            let mut shelves = view.shelves.iter().filter(|(_, owner)| **owner == node);
            shelves.any(|(shelf, _)| disks.get(shelf) == Some(&Disk::Ssd))
        };
        // One that should become empty counts neither as full nor as empty
        let mut levels = BTreeMap::new();
        {
            let (survey, good) = (self.survey.borrow(), self.good_nodes());
            let over: BTreeSet<_> = survey
                .groups
                .values()
                .filter(|group| group.data.iter().all(|volume| is_unused(key(volume))))
                .map(|group| group.id)
                .collect();
            for (shelf, volumes) in &survey.volumes {
                let Some(node) = view.shelves.get(shelf).filter(|id| good.iter().any(|node| node.id == **id))
                else {
                    continue;
                };
                let Some(stats) = stats.get(shelf).filter(|stats| stats.total_bytes > 0) else { continue };
                let is_hdd = disks.get(shelf) == Some(&Disk::Hdd);
                if view.leaving.contains_key(shelf) || (is_hdd && has_ssd(*node)) {
                    continue;
                }
                let used = volumes.values().map(|volume| match survey.grouped.get(&volume.key) {
                    Some(group) if over.contains(group) => 0,
                    Some(_) => volume.length,
                    None => match self.known.get(volume.key) {
                        Some(Known::Unused { .. }) => 0,
                        Some(Known::Used { usage, .. }) => usage.bytes,
                        _ => volume.length,
                    },
                });
                let level = Level {
                    node: *node,
                    zone: view.zones.get(*shelf).unwrap_or_default().to_owned(),
                    used: used.sum(),
                    size: stats.total_bytes,
                    is_open: stats.status == ShelfStatus::Online && !self.missed.borrow().contains_key(shelf),
                };
                levels.insert(*shelf, level);
            }
        }

        // What can move: groups that are whole, and old volumes that are in none
        let mut units = Vec::new();
        let mut volumes = Vec::new();
        let groups = if scheme.is_some() { self.survey.borrow().all_groups() } else { Vec::new() };
        for group in groups {
            let has_shape = scheme.is_some_and(|scheme| {
                (group.data.len(), group.data.len() + group.parity.len()) == (scheme.data(), scheme.volumes())
            });
            if has_shape
                && self.is_old(group.created_ms)
                && self.is_here(&group)
                && !self.has_damaged(&group)
                && self.troubles.may_try(group.id, 0)
                && group.volumes().all(|volume| levels.contains_key(&volume.shelf))
                && !group.data.iter().all(|volume| is_unused(key(volume)))
            {
                volumes.push(group.volumes().map(|volume| (volume.shelf, volume.length)).collect());
                units.push(Unit::Group(group));
            }
        }
        self.leveled.borrow_mut().retain(|_, at| at.elapsed() < self.options.look_again);
        for volume in self.old_volumes().into_iter().filter(|volume| volume.kind == VolumeKind::Data) {
            if let Some(Known::Used { usage, .. }) = self.known.get(volume.key)
                && usage.chunks > 0
                && levels.contains_key(&volume.key.shelf)
                && !self.leveled.borrow().contains_key(&volume.key)
            {
                volumes.push(vec![(volume.key.shelf, usage.bytes)]);
                units.push(Unit::Volume(volume));
            }
        }

        // The node picks the disk. If it isn't one that is emptier than the old one, its others are
        // left alone for a while, or data would go there again and again
        let is_better = |new: ShelfId, old: ShelfId| {
            let levels = levels.get(&new).zip(levels.get(&old));
            levels.is_some_and(|(new, old)| old.part() - new.part() > most)
        };
        let note_missed = |shelf: ShelfId| {
            let node = self.view().shelves.get(&shelf).copied();
            let others = levels.iter().filter(|(_, level)| Some(level.node) == node);
            self.missed.borrow_mut().extend(others.map(|(shelf, _)| (*shelf, Instant::now())));
        };
        for (unit, places) in plan(levels.clone(), &volumes, most) {
            if places.iter().any(|(_, new)| self.missed.borrow().contains_key(new)) {
                continue;
            }
            self.step().await;
            if start.elapsed() >= self.options.interval {
                return;
            }
            match &units[unit] {
                Unit::Volume(volume) => {
                    let Some((from, to)) = places.first() else { continue };
                    if !self.can_ask(*from) || !self.survey.borrow().is_free(volume.key) {
                        continue;
                    }
                    // Each chunk to the first of these that has none of its copies
                    // Not to one that gets nothing, as its node would write it to another disk
                    let full = levels[from].part();
                    let is_emptier = |(shelf, new): &(&ShelfId, &Level)| {
                        new.is_open && full - new.part() > most && !self.missed.borrow().contains_key(*shelf)
                    };
                    let mut emptier = vec![levels[to].node];
                    emptier.extend(levels.iter().filter(is_emptier).map(|(_, new)| new.node));
                    self.leveled.borrow_mut().insert(volume.key, Instant::now());
                    let landed = RefCell::default();
                    self.volume_empty(volume, Some((&emptier, &landed))).await;
                    let landed: BTreeMap<_, u64> = landed.into_inner();
                    let missed = || landed.iter().filter(|(new, _)| !is_better(**new, *from));
                    if 2 * missed().map(|(_, bytes)| bytes).sum::<u64>() > landed.values().sum() {
                        missed().for_each(|(new, _)| note_missed(*new));
                    }
                }
                Unit::Group(group) => {
                    let _slot = self.group_slots.take().await;
                    let (view, good) = (self.view(), self.good_nodes());
                    let Some(scheme) = scheme.filter(|_| self.survey.borrow().groups.contains_key(&group.id))
                    else {
                        continue;
                    };
                    let mut sources: VecDeque<_> = self.group_sources(group, true).into();
                    let limit = self.limit_for(scheme, &sources);
                    let mut nodes = Vec::new();
                    for volume in group.volumes() {
                        let new = places.iter().find(|(old, _)| *old == volume.shelf).map(|(_, new)| *new);
                        let node = view.shelves.get(&new.unwrap_or(volume.shelf));
                        let is_fit = |node: &&Node| {
                            !node.record.replica_address.is_empty()
                                && has_room(node, limit, false)
                                && !self.distrusted.borrow().contains_key(&node.id)
                                && !nodes.contains(&node.id)
                        };
                        let node = good
                            .iter()
                            .filter(is_fit)
                            .find(|good| Some(&good.id) == node)
                            .map(|node| node.id);
                        nodes.extend(node);
                    }
                    if nodes.len() < scheme.volumes() {
                        continue;
                    }
                    let (mut is_whole, began_ms) = (true, now_ms());
                    while !sources.is_empty() {
                        let writer = self.group_begin_at(scheme, limit, nodes.clone(), false);
                        match self.group_make(writer, &mut sources, &RefCell::default()).await {
                            Ok(is_done) => is_whole &= is_done,
                            Err(error) => {
                                is_whole = false;
                                self.note_problem();
                                tracing::warn!(group = %group.id, %error, "can't move a group to emptier disks");
                                break;
                            }
                        }
                    }
                    let made: Vec<_> = {
                        let survey = self.survey.borrow();
                        let made = survey.groups.values().filter(|made| made.created_ms >= began_ms);
                        made.cloned().collect()
                    };
                    for made in made {
                        let shelves: Vec<_> = made.volumes().map(|volume| volume.shelf).collect();
                        if !shelves.iter().map(|shelf| view.shelves.get(shelf)).eq(nodes.iter().map(Some)) {
                            continue;
                        }
                        for (new, old) in shelves.into_iter().zip(group.volumes().map(|volume| volume.shelf))
                        {
                            if places.iter().any(|(moved, _)| *moved == old) && !is_better(new, old) {
                                note_missed(new);
                            }
                        }
                    }
                    // Later and later, or it would be written anew in each round
                    if !is_whole {
                        self.troubles.note(group.id, 0, self.options.repair_interval);
                    }
                    self.group_tend(group).await;
                }
            }
        }
    }
}

fn key(volume: &GroupVolume) -> VolumeKey {
    VolumeKey { shelf: volume.shelf, volume: volume.volume }
}

#[cfg(test)]
#[path = "tests/spread.rs"]
mod tests;
