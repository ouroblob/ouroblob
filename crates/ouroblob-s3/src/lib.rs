//! The S3 interface of ouroblob: an HTTP server, on top of any [`Store`].

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

mod answer;
mod auth;
mod body_hash;
mod buckets;
mod checksum;
mod cors;
mod data;
mod encoding;
mod expiry;
mod gateway;
#[cfg(test)]
mod memory;
mod object_read;
mod object_write;
mod payload;
mod sdk_store;
mod server;
mod steady_store;
mod store;
mod uploads;
mod xml;

pub use data::SdkObjectReader;
pub use data::SdkObjectWriter;
pub use data::SdkPartWriter;
pub use gateway::metrics;
pub use server::AccessKey;
pub use server::Error;
pub use server::Server;
pub use server::ServerCertificate;
pub use server::ServerOptions;
pub use store::Bucket;
pub use store::Condition;
pub use store::Object;
pub use store::ObjectEntry;
pub use store::ObjectList;
pub use store::ObjectPart;
pub use store::ObjectReader;
pub use store::Part;
pub use store::PartId;
pub use store::PartList;
pub use store::Range;
pub use store::Store;
pub use store::StoreError;
pub use store::Upload;
pub use store::UploadEntry;
pub use store::UploadList;
pub use store::Writer;
pub use store::WriterOptions;

#[cfg(test)]
#[path = "tests/client.rs"]
mod client;
#[cfg(test)]
#[path = "tests/random.rs"]
mod random;
