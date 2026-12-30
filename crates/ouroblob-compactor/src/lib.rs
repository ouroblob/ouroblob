//! The compactor of ouroblob: it frees the space of deleted objects, and makes the
//! copies that are missing.
#![allow(dead_code, reason = "what uses it is still to come")]

mod cluster_view;
mod compactor;
mod empty;
mod error;
mod fetch;
mod free;
mod group_make;
mod group_source;
mod group_writer;
mod groups;
mod grpc_nodes;
mod grpc_writer;
mod known;
mod listed;
mod look;
mod node_clients;
mod nodes;
mod numbers;
mod options;
mod placement;
mod presence;
mod rate;
mod repair;
mod restored;
mod survey;
mod volume;
mod volume_chunks;
mod walk;

pub use compactor::Compactor;
pub use error::Error;
pub use grpc_nodes::GrpcNodes;
pub use grpc_writer::GrpcWriter;
pub use nodes::Nodes;
pub use nodes::VolumeWriter;
pub use numbers::Numbers;
pub use options::CompactorOptions;
pub use volume::ListedChunk;
pub use volume::VolumeInfo;
pub use volume::VolumeKey;
pub use volume::VolumeKind;
