//! How data gets to other zones that is placed badly: it was written while a zone was away,
//! or before the nodes had zones.

use std::collections::BTreeMap;

use ouroblob_catalog::Catalog;
use ouroblob_group::Scheme;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;

use crate::Compactor;
use crate::Nodes;
use crate::view::Presence;

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Whether there are enough zones and nodes for groups that outlive the loss of a zone.
    /// Those count that are away, too, unless they have been for so long that nobody can
    /// expect them back.
    pub(crate) fn can_outlive_zone(&self, scheme: Scheme) -> bool {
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
        zones.values().map(|nodes| *nodes.min(&most)).sum::<usize>() >= scheme.volumes()
    }
}
