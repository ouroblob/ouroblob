use std::collections::BTreeMap;

use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::Node;
use crate::ShelfRecord;
use crate::ShelfState;

/// In which zone each shelf is that can have data, and what the loss of a zone would do.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Zones(BTreeMap<ShelfId, String>);

impl Zones {
    /// Finds out the zones of all shelves in `records`: a shelf is in that of the live node
    /// that has it. If none has it now, it is in the one where it was `last`, or else in
    /// that where it was registered. One without a record, as nobody can read that, is only there
    /// if a node has it or if it was there `last`.
    pub fn new<'a>(
        records: impl IntoIterator<Item = &'a ShelfRecord>,
        nodes: &[Node],
        shelves: &[(ShelfId, NodeId)],
        last: &Self,
    ) -> Self {
        let mut zones = last.0.clone();
        for ShelfRecord { id, state, shelf, .. } in records {
            if matches!(state, ShelfState::Registered | ShelfState::Drained | ShelfState::Removed) {
                zones.remove(id);
            } else {
                zones.entry(*id).or_insert_with(|| shelf.zone.clone());
            }
        }
        for (shelf, owner) in shelves {
            if let Some(node) = nodes.iter().find(|node| node.id == *owner) {
                zones.insert(*shelf, node.record.zone.clone());
            }
        }
        Self(zones)
    }

    /// Returns all shelves with their zones, in the order of their ids.
    pub fn iter(&self) -> impl Iterator<Item = (ShelfId, &str)> {
        self.0.iter().map(|(shelf, zone)| (*shelf, zone.as_str()))
    }

    /// Returns the zone of a shelf, unless nobody knows the shelf or it is empty for good.
    pub fn get(&self, shelf: ShelfId) -> Option<&str> {
        self.0.get(&shelf).map(String::as_str)
    }

    /// Whether data would still be there if any one of the zones was lost.
    ///
    /// `shelves` has where each copy or volume of it is, of which as many as `needed` are
    /// enough: one of the copies of a chunk, or as many volumes of a group as it has with
    /// data. Without zones, all shelves are in the same one, so nothing outlives it.
    pub fn is_safe(&self, shelves: impl IntoIterator<Item = ShelfId>, needed: usize) -> bool {
        let zones: Vec<_> = shelves.into_iter().filter_map(|shelf| self.get(shelf)).collect();
        zones.iter().all(|lost| zones.iter().filter(|zone| *zone != lost).count() >= needed)
            && zones.len() >= needed
    }
}

#[cfg(test)]
#[path = "tests/zones.rs"]
mod tests;
