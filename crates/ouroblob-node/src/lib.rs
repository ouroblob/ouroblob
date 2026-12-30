//! A node of ouroblob: it opens the shelves on its disks, and tells the cluster
//! that it has them.

mod options;
#[allow(dead_code, reason = "starting a node needs it")]
mod probe;

pub use options::NodeOptions;
pub use options::ShelfOptions;
