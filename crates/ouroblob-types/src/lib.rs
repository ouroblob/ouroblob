//! The types that the crates of ouroblob share.

mod disk;
mod id;

pub use disk::Disk;
pub use id::NodeId;
pub use id::ShelfId;
pub use id::VolumeId;
pub use uuid::Uuid;
