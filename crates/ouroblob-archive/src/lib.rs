//! Keeps old volumes in a bucket of any S3 server.
//!
//! [`Bucket`] is a small client of S3, with only what an archive needs.

mod bucket;
mod connection;
mod error;
mod list;
mod upload;

pub use bucket::Bucket;
pub use bucket::BucketOptions;
pub use error::Error;
pub use list::ListedObject;
pub use list::ListedUpload;
pub use list::ObjectList;
pub use upload::Upload;
