use std::path::PathBuf;

use ouroblob_types::NodeId;

/// What a node is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeOptions {
    /// Its id. No other node may have the same.
    pub id: NodeId,
    /// The zone it is in.
    pub zone: String,
    /// Where its disks are: each directory in it is a shelf, and its name is only
    /// for people.
    pub dir: PathBuf,
}
