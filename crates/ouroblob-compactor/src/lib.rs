//! The compactor of ouroblob: it frees the space of deleted objects, and makes the
//! copies that are missing.

mod archive;
mod check;
mod clocks;
mod compactor;
mod compare;
mod error;
mod free;
mod group_make;
mod groups;
mod grpc_nodes;
mod nodes;
mod repair;
mod restore;
mod spread;
mod survey;
mod values;
mod view;
mod walk;
mod watched;

pub use archive::ArchiveOptions;
pub use archive::WATCHES;
pub use compactor::Compactor;
pub use compactor::CompactorOptions;
pub use compactor::Numbers;
pub use error::Error;
pub use grpc_nodes::GrpcNodes;
pub use grpc_nodes::GrpcWriter;
pub use nodes::CopyState;
pub use nodes::ExpectedCopy;
pub use nodes::ListedChunk;
pub use nodes::MAX_CHECKS;
pub use nodes::Nodes;
pub use nodes::VolumeInfo;
pub use nodes::VolumeKey;
pub use nodes::VolumeKind;
pub use nodes::VolumeList;
pub use nodes::VolumeWriter;
