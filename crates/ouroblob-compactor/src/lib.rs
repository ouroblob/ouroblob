//! The compactor of ouroblob: it frees the space of deleted objects, and makes the
//! copies that are missing.

mod error;
mod nodes;
mod volume;

pub use error::Error;
pub use nodes::Nodes;
pub use volume::ListedChunk;
pub use volume::VolumeInfo;
pub use volume::VolumeKey;
pub use volume::VolumeKind;
