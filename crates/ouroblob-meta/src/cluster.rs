use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::CompactorStats;
use crate::Error;
use crate::NodeRecord;
use crate::NodeStats;
use crate::ShelfStats;

/// A live node, as others see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// Its id.
    pub id: NodeId,
    /// What it said when it started, such as its addresses and its zone.
    pub record: NodeRecord,
    /// How much room it has, once it has reported that.
    pub stats: Option<NodeStats>,
}

/// What others have to know about the nodes, to read and write data on them.
///
/// It comes from what this process remembers. A change is seen a moment later, or
/// up to 10 seconds later while the connection to the store is lost. A node that
/// has crashed stays until its session times out, and so do its shelves.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Cluster {
    /// Returns all live nodes, in the order of their ids.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn node_list(&self) -> Result<Vec<Node>, Error>;

    /// Returns the node that has the shelf now, if one has.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn shelf_owner(&self, shelf: ShelfId) -> Result<Option<NodeId>, Error>;

    /// Returns all shelves that a node has now, each with its node, in the order of
    /// their ids. It always asks the store.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn shelf_list(&self) -> Result<Vec<(ShelfId, NodeId)>, Error>;

    /// Returns how the shelves are that nodes have now, as far as those have told it, in the
    /// order of their ids. It always asks the store.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn shelf_stats_list(&self) -> Result<Vec<(ShelfId, ShelfStats)>, Error>;

    /// Returns what the last compactor has found out, if there was one. It always asks the
    /// store.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn compactor_stats(&self) -> Result<Option<CompactorStats>, Error>;

    /// Returns what the clock of the store says, in milliseconds since 1970. It writes a record
    /// for that.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn store_time(&self) -> Result<u64, Error>;
}

#[cfg(test)]
#[path = "tests/cluster.rs"]
pub(crate) mod tests;
