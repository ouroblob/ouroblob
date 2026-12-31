use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::ShelfState;

/// Why an operation on the cluster state failed.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Another live node has the shelf.
    #[error("shelf {shelf} belongs to node {node}")]
    ShelfClaimed {
        /// The shelf.
        shelf: ShelfId,
        /// The node that has it.
        node: NodeId,
    },
    /// Another live process has the id of this node.
    #[error("another process runs as node {node}")]
    NodeClaimed {
        /// The id.
        node: NodeId,
    },
    /// Another live process is the compactor.
    #[error("another process is the compactor")]
    CompactorClaimed,
    /// This process hasn't claimed the node or shelf, or has lost it since.
    #[error("{key} is not claimed by this process")]
    NotClaimed {
        /// The key of the claim.
        key: String,
    },
    /// No shelf is registered with the uuid.
    #[error("no shelf is registered as {uuid}")]
    UnknownShelf {
        /// The uuid.
        uuid: Uuid,
    },
    /// The shelf is not in the state that it should change from.
    #[error("shelf {uuid} is in another state: {found:?}")]
    UnexpectedState {
        /// The uuid of the shelf.
        uuid: Uuid,
        /// The state it is in.
        found: ShelfState,
    },
    /// A record is damaged, or was written by a newer version.
    #[error("record {key}: {reason}")]
    Invalid {
        /// The key of the record.
        key: String,
        /// What is wrong with it.
        reason: String,
    },
    /// The cluster was upgraded, and this version of the program is too old for it.
    #[error(
        "the cluster needs a newer version of ouroblob: it has format {found}, and this one knows only {known}"
    )]
    TooOld {
        /// The format of the cluster.
        found: u32,
        /// The highest one that this version knows.
        known: u32,
    },
    /// The store has lost the last number that a shelf got. Another disk may have the next one.
    #[error("Oxia has lost records, so no new disk can get a number: see skills/backup")]
    SequenceLost,
    /// The store of the cluster state can't be reached, or doesn't answer. It may
    /// work later.
    #[error("the meta store can't be reached: {0}")]
    Unreachable(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The store of the cluster state failed.
    #[error("the meta store failed: {0}")]
    Store(#[source] Box<dyn std::error::Error + Send + Sync>),
}
