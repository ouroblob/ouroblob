use std::cell::RefCell;
use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;

use ouroblob_types::NodeId;

/// How long a failure of a node is remembered.
const MEMORY: Duration = Duration::from_secs(10);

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

/// Remembers which nodes have failed a moment ago.
#[derive(Debug, Default)]
pub(crate) struct Failures(RefCell<HashMap<NodeId, (Instant, Health)>>);

impl Failures {
    pub(crate) fn note(&self, node: NodeId, health: Health) {
        let mut failures = self.0.borrow_mut();
        failures.retain(|_, (since, _)| since.elapsed() < MEMORY);
        failures.insert(node, (Instant::now(), health));
    }

    pub(crate) fn health(&self, node: NodeId) -> Health {
        match self.0.borrow().get(&node) {
            Some((since, health)) if since.elapsed() < MEMORY => *health,
            _ => Health::Good,
        }
    }
}
