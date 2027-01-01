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
    /// The last upgrade isn't finished, so a version may still run that is too old to work with this
    /// one.
    #[error(
        "the upgrade of the cluster to 0.2.0 isn't finished: it has format {found}. Go to 0.2.0 first, and run \
         its `ouroblob finish-upgrade`"
    )]
    Skipped {
        /// The format of the cluster.
        found: u32,
    },
    /// Older versions of the program may still run, which don't know this.
    #[error(
        "the cluster has format {found}, and this needs {needed}. Once nothing older runs any more, run \
         `ouroblob finish-upgrade`"
    )]
    NotUpgraded {
        /// The format of the cluster.
        found: u32,
        /// The one that it takes.
        needed: u32,
    },
    /// Oxia doesn't have the namespace. Nobody but its config can make one.
    #[error(
        "Oxia has no namespace {name}: the config of its coordinator has to name it, see skills/getting-started"
    )]
    NoNamespace {
        /// The name.
        name: String,
    },
    /// Nothing in the namespace says that it is one of a cluster.
    #[error(
        "there is no cluster in the namespace {namespace} of Oxia. The config of its nodes says in which one \
         it is, and its first node begins it"
    )]
    NoCluster {
        /// The name of the namespace.
        namespace: String,
    },
    /// The namespace has something else in it than it should.
    #[error("the namespace {name} of Oxia can't be used for this: {reason}")]
    NamespaceTaken {
        /// The name of the namespace.
        name: String,
        /// Why that is so.
        reason: &'static str,
    },
    /// The store has lost some keys of a namespace, or somebody has made it anew.
    #[error("Oxia has lost keys of the namespace {name} ({lost} of {of} marks are gone): see skills/backup")]
    NamespaceLost {
        /// The name of the namespace.
        name: String,
        /// How many marks are gone.
        lost: usize,
        /// How many there should be.
        of: usize,
    },
    /// The store has lost the last number that a shelf got. Another disk may have the next one.
    #[error("Oxia has lost records, so no new disk can get a number: see skills/backup")]
    SequenceLost,
    /// This process has closed the client of the store, so nothing was asked.
    #[error("the client is closed")]
    Closed,
    /// The write could not be done, and nothing has changed.
    #[error("nothing was written: {0}")]
    NotDone(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The store never takes such a write.
    #[error("it can't be written: {0}")]
    Refused(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The store of the cluster state can't be reached, or doesn't answer. It may
    /// work later.
    #[error("the meta store can't be reached: {0}")]
    Unreachable(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The store of the cluster state failed.
    #[error("the meta store failed: {0}")]
    Store(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl Error {
    /// Whether a write that has failed with this has surely changed nothing.
    pub fn has_changed_nothing(&self) -> bool {
        matches!(self, Self::Closed | Self::NotDone(_) | Self::Refused(_))
    }
}
