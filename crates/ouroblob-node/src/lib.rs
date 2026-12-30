//! A node of ouroblob: it opens the shelves on its disks, and tells the cluster
//! that it has them.

mod ctl;
mod error;
mod options;
mod probe;
mod stats;

pub use ctl::Ctl;
pub use error::Error;
pub use options::NodeOptions;
pub use options::ShelfOptions;
