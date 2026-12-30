//! The compactor of ouroblob: it frees the space of deleted objects, and makes the
//! copies that are missing.
#![allow(dead_code, reason = "what uses it is still to come")]

mod check;
mod compactor;
mod error;
mod free;
mod group_make;
mod groups;
mod grpc_nodes;
mod nodes;
mod repair;
mod restore;
mod survey;
mod view;
mod walk;
mod watched;

pub use compactor::Compactor;
pub use compactor::CompactorOptions;
pub use compactor::Numbers;
pub use error::Error;
pub use grpc_nodes::GrpcNodes;
pub use grpc_nodes::GrpcWriter;
pub use nodes::ListedChunk;
pub use nodes::Nodes;
pub use nodes::VolumeInfo;
pub use nodes::VolumeKey;
pub use nodes::VolumeKind;
pub use nodes::VolumeWriter;
