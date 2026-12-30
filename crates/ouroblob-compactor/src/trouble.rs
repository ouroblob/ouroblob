//! Which groups could not be saved, and when they are tried again.

use std::cell::RefCell;
use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;

use ouroblob_types::Uuid;

/// The longest time until a group is tried again.
const MAX_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

/// The groups that could not be saved as a whole, and when to try each of them again.
#[derive(Debug, Default)]
pub(crate) struct Troubles(RefCell<HashMap<Uuid, Trouble>>);

#[derive(Clone, Copy, Debug)]
struct Trouble {
    /// How many volumes were lost.
    lost: usize,
    /// How long to wait after the last try.
    wait: Duration,
    at: Instant,
}

impl Troubles {
    /// Whether it makes sense to try again, as some time has passed or a volume is back.
    pub(crate) fn may_try(&self, group: Uuid, lost: usize) -> bool {
        let troubles = self.0.borrow();
        troubles.get(&group).is_none_or(|trouble| lost < trouble.lost || trouble.at.elapsed() >= trouble.wait)
    }

    /// Notes that a try has failed. The next one waits for `first`, and then each time twice
    /// as long as before.
    pub(crate) fn note(&self, group: Uuid, lost: usize, first: Duration) {
        let mut troubles = self.0.borrow_mut();
        let last = troubles.get(&group).filter(|trouble| lost >= trouble.lost);
        let wait = last.map_or(first, |last| last.wait * 2).min(MAX_WAIT);
        troubles.insert(group, Trouble { lost, wait, at: Instant::now() });
    }

    pub(crate) fn forget(&self, group: Uuid) {
        self.0.borrow_mut().remove(&group);
    }
}
