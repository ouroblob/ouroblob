use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::time::Instant;

use ouroblob_types::ShelfId;

use crate::VolumeKey;

/// What is known about a volume that nobody writes to any more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Known {
    /// Nothing in it was used at that time, which was after it had become too old for
    /// anybody to begin to use it.
    Unused {
        /// When.
        since: Instant,
    },
    /// Something was used at that time, or nobody could tell.
    Used {
        /// When.
        at: Instant,
    },
}

/// What was learned about volumes, so that they aren't read again in each round. It is
/// never needed: whoever knows nothing looks again.
#[derive(Debug, Default)]
pub(crate) struct KnownVolumes(RefCell<HashMap<VolumeKey, Known>>);

impl KnownVolumes {
    pub(crate) fn get(&self, volume: VolumeKey) -> Option<Known> {
        self.0.borrow().get(&volume).copied()
    }

    pub(crate) fn set(&self, volume: VolumeKey, known: Known) {
        self.0.borrow_mut().insert(volume, known);
    }

    /// Forgets the volumes that the shelf doesn't have any more.
    pub(crate) fn retain(&self, shelf: ShelfId, volumes: &HashSet<VolumeKey>) {
        self.0.borrow_mut().retain(|key, _| key.shelf != shelf || volumes.contains(key));
    }
}
