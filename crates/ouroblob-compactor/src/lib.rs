//! The compactor of ouroblob: it frees the space of deleted objects, and makes the
//! copies that are missing.

mod check;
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
mod known;
mod listed;
mod look;
mod mend;
mod nodes;
mod pause;
mod placement;
mod presence;
mod repair;
mod rescue;
mod restoration;
mod restored;
mod scatter;
mod survey;
mod trouble;
mod volume_chunks;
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
