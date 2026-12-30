use std::cell::RefCell;
use std::collections::HashMap;
use std::time::Instant;

use ouroblob_types::ShelfId;

use crate::VolumeKey;

/// About what the largest chunk takes that there can be.
const MAX_CHUNK: u64 = 9 << 20;

/// How much of a volume is used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Usage {
    /// How many chunks are used.
    pub(crate) chunks: u64,
    /// What they take in the volume.
    pub(crate) bytes: u64,
    /// What all of its chunks take. The rest of the volume is empty, and would be so in
    /// another one, too.
    pub(crate) all: u64,
    /// Its part of what is used if each chunk is shared by the volumes that have copies.
    pub(crate) unique: u64,
    /// What the largest chunk takes that is used.
    pub(crate) largest: u64,
}

impl Usage {
    /// What is known if nobody can tell.
    pub(crate) fn unknown(length: u64) -> Self {
        Self { chunks: 1, bytes: length, all: length, unique: length, largest: length.min(MAX_CHUNK) }
    }

    /// Whether less than a part of it is used.
    pub(crate) fn is_little(&self, part: f64) -> bool {
        (self.bytes as f64) < part * self.all as f64
    }
}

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
        /// How much.
        usage: Usage,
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

impl Known {
    /// A volume that was just found to be damaged.
    pub(crate) fn damaged() -> Self {
        Self::Damaged { unlisted_since: None, is_unused: false }
    }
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

    /// Lets a volume that nothing uses wait once more.
    pub(crate) fn put_off(&self, volume: VolumeKey) {
        if let Some(Known::Unused { since }) = self.0.borrow_mut().get_mut(&volume) {
            *since = Instant::now();
        }
    }

    pub(crate) fn forget(&self, volume: VolumeKey) {
        self.0.borrow_mut().remove(&volume);
    }

    /// Forgets the volumes of a shelf that aren't there any more.
    pub(crate) fn retain(&self, shelf: ShelfId, is_there: impl Fn(&VolumeKey) -> bool) {
        self.0.borrow_mut().retain(|key, _| key.shelf != shelf || is_there(key));
    }
}
