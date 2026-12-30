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
    /// It has something that can't be read, so nobody can say what isn't used. Reading it
    /// again doesn't help, but whoever goes through the whole catalog can find out that
    /// nothing in it is listed.
    Damaged {
        /// When nothing was for the first time, if that is so.
        unlisted_since: Option<Instant>,
        /// Whether nothing was again when the readers had their time.
        is_unused: bool,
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

    /// Returns the volumes that are damaged.
    pub(crate) fn damaged(&self) -> Vec<VolumeKey> {
        let known = self.0.borrow();
        let damaged = known.iter().filter(|(_, known)| matches!(known, Known::Damaged { .. }));
        damaged.map(|(volume, _)| *volume).collect()
    }

    pub(crate) fn set(&self, volume: VolumeKey, known: Known) {
        self.0.borrow_mut().insert(volume, known);
    }

    /// Forgets the volumes that the shelf doesn't have any more.
    pub(crate) fn retain(&self, shelf: ShelfId, volumes: &HashSet<VolumeKey>) {
        self.0.borrow_mut().retain(|key, _| key.shelf != shelf || volumes.contains(key));
    }
}
