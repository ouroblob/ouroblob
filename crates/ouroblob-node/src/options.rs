use std::path::PathBuf;

use ouroblob_types::Disk;
use ouroblob_types::NodeId;

/// What a node is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeOptions {
    /// Its id. No other node may have the same.
    pub id: NodeId,
    /// The zone it is in.
    pub zone: String,
    /// The shelves on its disks.
    pub shelves: Vec<ShelfOptions>,
}

/// Where a shelf is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShelfOptions {
    /// Its directory, which must exist.
    pub dir: PathBuf,
    /// The kind of disk it is on.
    pub disk: Disk,
}
