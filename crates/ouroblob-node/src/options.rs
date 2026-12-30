use std::path::PathBuf;

use ouroblob_types::NodeId;

/// What a node is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeOptions {
    /// Its id. No other node may have the same.
    pub id: NodeId,
    /// The zone it is in.
    pub zone: String,
    /// Where users reach it, such as `10.0.0.5:7000`. Empty without a service.
    pub data_address: String,
    /// Where other nodes reach it. Empty without a service for them.
    pub replica_address: String,
    /// Where its disks are: each one that is mounted in a directory in it is a shelf, and so are
    /// the directories `disk1` to `disk99`. The name is only for people.
    pub dir: PathBuf,
    /// Whether to take a directory where nothing is mounted. Shelves are then known
    /// by a UUID in their directory, and not by that of their file system, so that
    /// several can share one.
    pub allow_unmounted: bool,
}
