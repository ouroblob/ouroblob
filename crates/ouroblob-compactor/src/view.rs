//! Which nodes and shelves there are, and where new data can go.

use std::cell::Cell;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Node;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::Compactor;

/// The nodes and shelves as they were at some time.
#[derive(Clone, Debug, Default)]
pub(crate) struct ClusterView {
    pub(crate) nodes: Vec<Node>,
    /// The shelves that a live node has, with their nodes.
    pub(crate) shelves: BTreeMap<ShelfId, NodeId>,
}

impl ClusterView {
    pub(crate) async fn read(cluster: &impl Cluster) -> Result<Self, Error> {
        let nodes = cluster.node_list().await?;
        let shelves = cluster.shelf_list().await?.into_iter();
        let shelves = shelves.filter(|(_, owner)| nodes.iter().any(|node| node.id == *owner)).collect();
        Ok(Self { nodes, shelves })
    }
}

impl<C, M: Cluster, N> Compactor<C, M, N> {
    /// Returns the nodes and shelves as they were a moment ago.
    pub(crate) fn view(&self) -> Rc<ClusterView> {
        self.view.borrow().clone()
    }

    /// Looks which nodes and shelves there are now.
    pub(crate) async fn look_around(&self) -> Result<(), Error> {
        let view = ClusterView::read(&self.cluster).await?;
        self.shelves.update(&view);
        self.view.replace(Rc::new(view));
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
    /// Whether one has come back.
    are_back: Cell<bool>,
}

impl Shelves {
    pub(crate) fn new(lost_after: Duration) -> Self {
        Self { lost_after, away_since: RefCell::default(), are_back: Cell::default() }
    }

    /// Notes which ones are there now.
    pub(crate) fn update(&self, view: &ClusterView) {
        let mut shelves = self.away_since.borrow_mut();
        for (shelf, since) in &mut *shelves {
            if !view.shelves.contains_key(shelf) {
                since.get_or_insert_with(Instant::now);
            }
        }
        for shelf in view.shelves.keys() {
            if let Some(Some(_)) = shelves.insert(*shelf, None) {
                self.are_back.set(true);
            }
        }
    }

    /// Returns whether a shelf has come back since the last question. A crash may have
    /// changed what it has.
    pub(crate) fn take_back(&self) -> bool {
        self.are_back.take()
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
/// possible, and there the one with the most room.
pub(crate) fn node_pick(
    nodes: &[Node],
    used: &[NodeId],
    preferred: Option<NodeId>,
    bytes: u64,
) -> Option<NodeId> {
    let in_zone =
        |zone: &str| nodes.iter().filter(|node| used.contains(&node.id) && node.record.zone == zone).count();
    let usable = nodes.iter().filter(|node| {
        !used.contains(&node.id) && !node.record.data_address.is_empty() && free_bytes(node) > RESERVE + bytes
    });
    let rank = |node: &&Node| {
        (Some(node.id) != preferred, in_zone(&node.record.zone), Reverse(free_bytes(node)), node.id)
    };
    usable.min_by_key(rank).map(|node| node.id)
}

#[cfg(test)]
#[path = "tests/view.rs"]
mod tests;
