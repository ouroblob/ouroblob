//! Which nodes work.

use std::cell::RefCell;
use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;

use ouroblob_types::NodeId;

/// How long a node is left alone at first.
const FIRST_WAIT: Duration = Duration::from_secs(60);
/// How long it is after it has failed again and again.
const MAX_WAIT: Duration = Duration::from_secs(16 * 60);
/// How many calls in a row must fail. A single one may be bad luck.
const CALLS: u32 = 2;

/// What a call wants from a node. A disk can fail to write, and still read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Purpose {
    Read,
    Write,
}

/// How a call to a node went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Works,
    Failed,
    /// Nobody can tell.
    Unknown,
    /// It has cost much time, so the next one should not do so, too.
    Costly,
}

#[derive(Clone, Copy, Debug)]
struct Trouble {
    /// How many calls have failed in a row.
    calls: u32,
    /// How long to leave the node alone.
    wait: Duration,
    /// Until when.
    until: Option<Instant>,
}

/// Remembers which nodes have failed. Each is tried again after some minutes, and forgotten
/// about once it works.
#[derive(Debug, Default)]
pub(crate) struct Health(RefCell<HashMap<(NodeId, Purpose), Trouble>>);

impl Health {
    pub(crate) fn note(&self, node: NodeId, purpose: Purpose, outcome: Outcome) {
        let mut troubles = self.0.borrow_mut();
        let calls = match outcome {
            Outcome::Works => {
                troubles.remove(&(node, purpose));
                return;
            }
            Outcome::Unknown => return,
            Outcome::Failed => 1,
            Outcome::Costly => CALLS,
        };
        let new = Trouble { calls: 0, wait: FIRST_WAIT, until: None };
        let trouble = troubles.entry((node, purpose)).or_insert(new);
        trouble.calls += calls;
        // Those that were under way when it began to fail tell nothing new
        if trouble.calls < CALLS || trouble.until.is_some_and(|until| until > Instant::now()) {
            return;
        }
        if trouble.until.is_some() {
            trouble.wait = MAX_WAIT.min(trouble.wait * 2);
        }
        trouble.until = Some(Instant::now() + trouble.wait);
        tracing::warn!(%node, ?purpose, wait = ?trouble.wait, "a node fails, and is left alone for a while");
    }

    /// Whether it makes sense to ask a node now.
    pub(crate) fn is_good(&self, node: NodeId, purpose: Purpose) -> bool {
        let troubles = self.0.borrow();
        let until = troubles.get(&(node, purpose)).and_then(|trouble| trouble.until);
        until.is_none_or(|until| until <= Instant::now())
    }
}

#[cfg(all(test, compio_sim))]
#[path = "tests/health.rs"]
mod tests;
