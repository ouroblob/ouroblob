//! The compactor of ouroblob: it frees the space of deleted objects, and makes the
//! copies that are missing.
#![allow(dead_code, reason = "what uses it is still to come")]

mod cluster_view;
mod error;
mod grpc_nodes;
mod node_clients;
mod nodes;
mod options;
mod placement;
mod rate;
mod volume;
mod volume_chunks;

pub use error::Error;
pub use grpc_nodes::GrpcNodes;
pub use nodes::Nodes;
pub use options::CompactorOptions;
pub use volume::ListedChunk;
pub use volume::VolumeInfo;
pub use volume::VolumeKey;
pub use volume::VolumeKind;
