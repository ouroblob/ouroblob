use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;

use ouroblob_types::ShelfId;

use crate::cluster_view::ClusterView;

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
