//! Which nodes and shelves there are, and where new data can go.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Meta;
use ouroblob_meta::Node;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::ShelfState;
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
        let shelves = self.cluster.shelf_list().await?.into_iter();
        let shelves: BTreeMap<_, _> =
            shelves.filter(|(_, owner)| nodes.iter().any(|node| node.id == *owner)).collect();
        let last = self.view().leaving.clone();
        let leaving = match self.cluster.shelf_records().await {
            Ok(records) => {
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
                leaving.collect()
            }
            // Everything else can go on
            Err(error) => {
                self.note_problem();
                tracing::warn!(%error, "can't find out which shelves should become empty");
                last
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
        self.view.replace(Rc::new(ClusterView { nodes, shelves, leaving }));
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
}

impl Shelves {
    pub(crate) fn new(lost_after: Duration) -> Self {
        Self { lost_after, away_since: RefCell::default(), are_back: Cell::default() }
    }

    /// Tells whether a shelf is there. The time of one that never was counts from the
    /// first question on.
    pub(crate) fn presence(&self, shelf: ShelfId) -> Presence {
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

/// Returns how much room a node has for new data.
pub(crate) fn free_bytes(node: &Node) -> u64 {
    let stats = node.stats.unwrap_or_default();
    let writable = [stats.ssd, stats.hdd].into_iter().filter(|disks| disks.writable > 0);
    writable.map(|disks| disks.free_bytes).sum()
}

/// Picks a node for `bytes` more, of what has copies on `used`, or nothing if none has
/// room. It takes `preferred` if it can, and then a node in a zone with as few copies as
/// possible. Of those, one with more room is more likely.
pub(crate) fn node_pick(
    nodes: &[Node],
    used: &[NodeId],
    preferred: Option<NodeId>,
    bytes: u64,
    rates: &Rates,
) -> Option<NodeId> {
    let in_zone =
        |zone: &str| nodes.iter().filter(|node| used.contains(&node.id) && node.record.zone == zone).count();
    let usable = nodes.iter().filter(|node| {
        !used.contains(&node.id) && !node.record.data_address.is_empty() && free_bytes(node) > RESERVE + bytes
    });
    let rank = |node: &Node| (Some(node.id) != preferred, in_zone(&node.record.zone));
    let mut ranked: Vec<_> = usable.map(|node| (rank(node), node)).collect();
    let best = ranked.iter().map(|(rank, _)| *rank).min()?;
    ranked.retain(|(rank, _)| *rank == best);
    let room = |node: &Node| (free_bytes(node) - RESERVE) >> 20;
    rates.choose(&ranked.iter().map(|(_, node)| (node.id, room(node).max(1))).collect::<Vec<_>>())
}

#[cfg(test)]
#[path = "tests/view.rs"]
mod tests;
