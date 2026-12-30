//! The buckets, objects and uploads of ouroblob, and where their data is.

#![allow(dead_code, reason = "the catalog isn't complete yet")]

mod bucket;
mod catalog;
mod chunk;
mod encoding;
mod error;
mod key;
mod list;
mod object;
mod owner;
mod part;
mod record;
mod record_catalog;
mod upload;

pub use catalog::Catalog;
pub use catalog::Condition;
pub use catalog::ObjectPage;
pub use catalog::Read;
pub use error::Error;
pub use owner::ChunkOwner;
pub use record::BucketRecord;
pub use record::Chunk;
pub use record::Contents;
pub use record::Headers;
pub use record::NewObject;
pub use record::NewPart;
pub use record::NewUpload;
pub use record::ObjectRecord;
pub use record::PartRecord;
pub use record::PartRef;
pub use record::Upload;
pub use record::UploadRecord;
pub use record_catalog::RecordCatalog;
