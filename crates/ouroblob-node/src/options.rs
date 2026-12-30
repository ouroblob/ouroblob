use std::path::PathBuf;

use ouroblob_types::NodeId;

/// What a node is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeOptions {
    /// Its id. No other node may have the same.
    pub id: NodeId,
    /// The zone it is in.
    pub zone: String,
    /// The directories of its shelves.
    pub shelves: Vec<PathBuf>,
}
