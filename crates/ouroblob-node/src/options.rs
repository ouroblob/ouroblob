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
    /// Where its disks are: each directory in it is a shelf, and its name is only
    /// for people.
    pub dir: PathBuf,
    /// Whether to take a directory where nothing is mounted. Its file system must
    /// still be that of no other shelf.
    pub allow_unmounted: bool,
}
