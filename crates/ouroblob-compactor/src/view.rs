//! Which nodes and shelves there are, and where new data can go.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use ouroblob_catalog::ARCHIVE_FILESYSTEM;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Meta;
use ouroblob_meta::Node;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::ShelfRecord;
use ouroblob_meta::ShelfRecords;
use ouroblob_meta::ShelfState;
use ouroblob_meta::Zones;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::watched::Rates;

/// The nodes and shelves as they were at some time.
#[derive(Clone, Debug, Default)]
pub(crate) struct ClusterView {
    pub(crate) nodes: Vec<Node>,
    /// The shelves that a live node has, with their nodes.
    pub(crate) shelves: BTreeMap<ShelfId, NodeId>,
    /// The shelves that should become empty, or are gone, whether a node has them or not.
    pub(crate) leaving: BTreeMap<ShelfId, Leaving>,
    /// Also those of the shelves that no node has now.
    pub(crate) zones: Zones,
    /// How many records of shelves can't be read.
    unread: usize,
}

/// A shelf that should become empty, so that its disk can be taken away.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Leaving {
    pub(crate) uuid: Uuid,
    /// The write of its record that says so. Another one may come after it was used again.
    pub(crate) version: RecordVersion,
    /// Whether the cluster was told that nothing is on it any more.
    pub(crate) is_drained: bool,
    /// When this process has found out about that write.
    pub(crate) since: Instant,
}

impl ClusterView {
    /// Whether a node has several of these shelves, so that they are lost together. Nobody knows
    /// where one is that no live node has.
    pub(crate) fn share_node(&self, shelves: impl IntoIterator<Item = ShelfId>) -> bool {
        let mut nodes = BTreeSet::new();
        shelves.into_iter().filter_map(|shelf| self.shelves.get(&shelf)).any(|node| !nodes.insert(*node))
    }

    /// Whether there are several zones, also if no node of one runs now. With a single one,
    /// nothing outlives it, and everybody knows.
    pub(crate) fn has_zones(&self) -> bool {
        let first = self.zones.iter().next().map(|(_, zone)| zone);
        self.zones.iter().any(|(_, zone)| Some(zone) != first)
    }
}

impl<C, M, N> Compactor<C, M, N> {
    /// Returns the nodes and shelves as they were a moment ago.
    pub(crate) fn view(&self) -> Rc<ClusterView> {
        self.view.borrow().clone()
    }
}

impl<C, M: Cluster + Meta, N> Compactor<C, M, N> {
    /// Looks which nodes and shelves there are now.
    pub(crate) async fn look_around(&self) -> Result<(), Error> {
        let nodes = self.cluster.node_list().await?;
        let mut owned = self.cluster.shelf_list().await?;
        owned.retain(|(_, owner)| nodes.iter().any(|node| node.id == *owner));
        let shelves: BTreeMap<_, _> = owned.iter().copied().collect();
        let view = self.view();
        let last = view.leaving.clone();
        let zones = |records: &[(ShelfRecord, RecordVersion)]| {
            Zones::new(records.iter().map(|(record, _)| record), &nodes, &owned, &view.zones)
        };
        let (leaving, zones, unread) = match self.cluster.shelf_records().await {
            Ok(ShelfRecords { found: mut records, damaged }) => {
                // An archive is no disk, and in no zone
                records.retain(|(record, _)| record.shelf.filesystem != ARCHIVE_FILESYSTEM);
                damaged.iter().for_each(|_| self.note_problem());
                for error in damaged.iter().filter(|_| damaged.len() != view.unread) {
                    tracing::error!(%error, "can't read the record of a shelf: nobody knows its zone while it is away, or whether it should become empty");
                }
                let zones = zones(&records);
                // What was known about the others stays
                let is_unread =
                    |leaving: &Leaving| records.iter().all(|(record, _)| record.shelf.uuid != leaving.uuid);
                let kept: Vec<_> =
                    last.iter().filter(|(_, last)| is_unread(last)).map(|(id, last)| (*id, *last)).collect();
                let leaving = records.into_iter().filter_map(|(record, version)| {
                    let is_drained = match record.state {
                        ShelfState::Draining => false,
                        // Nothing lists what was on a shelf that is gone, or it is repaired
                        ShelfState::Drained | ShelfState::Removed => true,
                        _ => return None,
                    };
                    let last = last.get(&record.id).filter(|last| last.version == version);
                    let since = last.map_or_else(Instant::now, |last| last.since);
                    Some((record.id, Leaving { uuid: record.shelf.uuid, version, is_drained, since }))
                });
                (leaving.chain(kept).collect(), zones, damaged.len())
            }
            // Everything else can go on
            Err(error) => {
                self.note_problem();
                tracing::warn!(%error, "can't find out which shelves should become empty");
                // The nodes have told their zones all the same
                (last.clone(), zones(&[]), view.unread)
            }
        };

        // Notes which ones are away since when, and which are back
        let mut away_since = self.shelves.away_since.borrow_mut();
        for (shelf, since) in &mut *away_since {
            if !shelves.contains_key(shelf) {
                since.get_or_insert_with(Instant::now);
            }
        }
        for shelf in shelves.keys() {
            if let Some(Some(_)) = away_since.insert(*shelf, None) {
                self.shelves.are_back.set(true);
            }
        }
        self.view.replace(Rc::new(ClusterView { nodes, shelves, leaving, zones, unread }));
        Ok(())
    }
}

/// Whether what is on a shelf can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Presence {
    /// A live node has it.
    Here,
    /// No node has it now, but it may well come back.
    Away,
    /// No node has had it for so long that it counts as gone.
    Lost,
}

/// Which shelves were there, and since when others are away.
#[derive(Debug)]
pub(crate) struct Shelves {
    lost_after: Duration,
    /// None for those that are here.
    away_since: RefCell<HashMap<ShelfId, Option<Instant>>>,
    /// Whether one has come back since somebody has asked. A crash may have changed what it
    /// has.
    pub(crate) are_back: Cell<bool>,
    /// Those that no node ever has, as they are in an archive.
    archives: RefCell<BTreeSet<ShelfId>>,
}

impl Shelves {
    pub(crate) fn new(lost_after: Duration) -> Self {
        let (away_since, are_back, archives) = Default::default();
        Self { lost_after, away_since, are_back, archives }
    }

    pub(crate) fn is_archive(&self, shelf: ShelfId) -> bool {
        self.archives.borrow().contains(&shelf)
    }

    /// Notes that a shelf is an archive.
    pub(crate) fn add_archive(&self, shelf: ShelfId) {
        self.archives.borrow_mut().insert(shelf);
    }

    /// Tells whether a shelf is there. The time of one that never was counts from the
    /// first question on.
    pub(crate) fn presence(&self, shelf: ShelfId) -> Presence {
        if self.is_archive(shelf) {
            return Presence::Here;
        }
        let mut shelves = self.away_since.borrow_mut();
        match shelves.entry(shelf).or_insert_with(|| Some(Instant::now())) {
            None => Presence::Here,
            Some(since) if since.elapsed() < self.lost_after => Presence::Away,
            Some(_) => Presence::Lost,
        }
    }

    /// Whether no node has had a shelf for that long.
    pub(crate) fn is_away_for(&self, shelf: ShelfId, time: Duration) -> bool {
        let since = self.away_since.borrow().get(&shelf).copied().flatten();
        since.is_some_and(|since| since.elapsed() >= time)
    }

    /// Returns those that count as gone.
    pub(crate) fn lost(&self) -> BTreeSet<ShelfId> {
        let shelves: Vec<_> = self.away_since.borrow().keys().copied().collect();
        shelves.into_iter().filter(|shelf| self.presence(*shelf) == Presence::Lost).collect()
    }
}

/// Room that is left alone on each node.
const RESERVE: u64 = 1 << 30;

/// Returns how much is free on the disks of a node, also on those that are full for users.
pub(crate) fn free_bytes(node: &Node) -> u64 {
    let stats = node.stats.unwrap_or_default();
    stats.ssd.free_bytes + stats.hdd.free_bytes
}

/// Whether a node can take so many bytes more. What doesn't free space in the end goes only to
/// one that isn't full for users, or there would soon be no room left to free any.
pub(crate) fn has_room(node: &Node, bytes: u64, frees_space: bool) -> bool {
    let is_open = node.stats.is_some_and(|stats| stats.ssd.writable + stats.hdd.writable > 0);
    (is_open || frees_space) && free_bytes(node) > RESERVE + bytes
}

/// Where the other copies of a chunk are, or the other volumes of a group.
#[derive(Clone, Debug, Default)]
pub(crate) struct Others {
    /// The nodes that can't get one more.
    pub(crate) nodes: Vec<NodeId>,
    /// The zone of each of the others, also of one that no node has now.
    pub(crate) zones: Vec<String>,
    /// The node to take if no zone has fewer others than its own.
    pub(crate) preferred: Option<NodeId>,
    /// How many others there may be in the zone of the new one, if not any number.
    pub(crate) most: Option<usize>,
    /// Whether the new one takes the place of more than it needs, which is freed then.
    pub(crate) frees_space: bool,
}

impl Others {
    /// Notes that a node gets one of them.
    pub(crate) fn add(&mut self, nodes: &[Node], node: NodeId) {
        self.nodes.push(node);
        let record = nodes.iter().find(|other| other.id == node).map(|node| &node.record);
        self.zones.extend(record.map(|record| record.zone.clone()));
    }

    /// Returns how many of them are in a zone.
    pub(crate) fn count_in(&self, zone: &str) -> usize {
        self.zones.iter().filter(|other| *other == zone).count()
    }
}

/// Picks a node for `bytes` more, or nothing if none has room. It is in a zone with as few of
/// the others as possible. Of those, one with more room is more likely.
pub(crate) fn node_pick(nodes: &[Node], others: &Others, bytes: u64, rates: &Rates) -> Option<NodeId> {
    let usable = nodes.iter().filter(|node| {
        !others.nodes.contains(&node.id)
            && !node.record.data_address.is_empty()
            && has_room(node, bytes, others.frees_space)
    });
    let rank = |node: &Node| (others.count_in(&node.record.zone), Some(node.id) != others.preferred);
    let mut ranked: Vec<_> = usable.map(|node| (rank(node), node)).collect();
    ranked.retain(|((in_zone, _), _)| others.most.is_none_or(|most| *in_zone <= most));
    let best = ranked.iter().map(|(rank, _)| *rank).min()?;
    ranked.retain(|(rank, _)| *rank == best);
    let room = |node: &Node| (free_bytes(node) - RESERVE) >> 20;
    rates.choose(&ranked.iter().map(|(_, node)| (node.id, room(node).max(1))).collect::<Vec<_>>())
}

#[cfg(test)]
#[path = "tests/view.rs"]
mod tests;
