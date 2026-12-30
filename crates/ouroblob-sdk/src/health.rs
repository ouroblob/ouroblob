use std::cell::RefCell;
use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;

use ouroblob_types::NodeId;

/// How long a failure of a node is remembered.
const MEMORY: Duration = Duration::from_secs(10);
/// How many answers may be late in that time until no more are expected.
const MAX_LATE: u32 = 3;

/// How the last calls to a node went, the best first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Health {
    /// Well, or there was none for a while.
    Good,
    /// One has failed. Another one that fails too doesn't take long.
    Failed,
    /// One had no answer. Another one would only take time.
    Silent,
}

/// Remembers which nodes have failed or were late a moment ago.
#[derive(Debug, Default)]
pub(crate) struct Failures(RefCell<HashMap<NodeId, Failure>>);

#[derive(Debug)]
struct Failure {
    since: Instant,
    health: Health,
    /// How many answers were late since then.
    late: u32,
}

impl Failures {
    pub(crate) fn note(&self, node: NodeId, health: Health) {
        self.forget_old();
        self.0.borrow_mut().insert(node, Failure { since: Instant::now(), health, late: 0 });
    }

    /// Notes that an answer is late. After a few of them, the node counts as silent. Returns
    /// whether this was the last one that it takes.
    #[allow(dead_code, reason = "what uses it is still to come")]
    pub(crate) fn note_late(&self, node: NodeId) -> bool {
        self.forget_old();
        let mut failures = self.0.borrow_mut();
        let new = || Failure { since: Instant::now(), health: Health::Good, late: 0 };
        let failure = failures.entry(node).or_insert_with(new);
        failure.late += 1;
        if failure.late == MAX_LATE {
            *failure = Failure { since: Instant::now(), health: Health::Silent, late: failure.late };
            return true;
        }
        false
    }

    pub(crate) fn health(&self, node: NodeId) -> Health {
        match self.0.borrow().get(&node) {
            Some(failure) if failure.since.elapsed() < MEMORY => failure.health,
            _ => Health::Good,
        }
    }

    fn forget_old(&self) {
        self.0.borrow_mut().retain(|_, failure| failure.since.elapsed() < MEMORY);
    }
}
