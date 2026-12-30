use std::cell::RefCell;
use std::collections::BTreeMap;
use std::time::Instant;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_meta::Cluster;

use crate::Compactor;
use crate::Nodes;
use crate::VolumeKey;
use crate::survey::Known;

/// Finds out which of some volumes no record of the catalog lists.
///
/// They must have been old enough before it begins that no new record can list them. A
/// chunk that a record lists goes to no other record, so each record must be seen once.
#[derive(Debug, Default)]
pub(crate) struct ListedVolumes(RefCell<BTreeMap<VolumeKey, bool>>);

impl ListedVolumes {
    pub(crate) fn new(volumes: Vec<VolumeKey>) -> Self {
        Self(RefCell::new(volumes.into_iter().map(|volume| (volume, false)).collect()))
    }

    /// Whether nobody wants to know anything.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.borrow().is_empty()
    }

    /// Notes the chunks of a record.
    pub(crate) fn note(&self, chunks: &[Chunk]) {
        let mut volumes = self.0.borrow_mut();
        if volumes.is_empty() {
            return;
        }
        for offset in chunks.iter().flat_map(|chunk| &chunk.offsets) {
            if let Some(is_listed) = volumes.get_mut(&VolumeKey::from(*offset)) {
                *is_listed = true;
            }
        }
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Notes what was found out about damaged volumes once all records were seen.
    pub(crate) fn note_listed(&self, listed: ListedVolumes) {
        for (volume, is_listed) in listed.0.into_inner() {
            let since = match self.known.get(volume) {
                Some(Known::Damaged { unlisted_since: Some(since), .. }) => since,
                _ => Instant::now(),
            };
            let known = Known::Damaged {
                unlisted_since: (!is_listed).then_some(since),
                is_unused: !is_listed && since.elapsed() >= self.options.delete_delay,
            };
            self.known.set(volume, known);
        }
        self.listed.set(Some(Instant::now()));
    }

    /// Whether another look at the whole catalog can tell that a damaged volume isn't used.
    pub(crate) fn is_list_due(&self) -> bool {
        self.listed.get().is_none_or(|at| at.elapsed() >= self.options.delete_delay)
            && self.known.damaged().iter().any(|volume| {
                matches!(self.known.get(*volume), Some(Known::Damaged { is_unused: false, .. }))
            })
    }
}
