//! The S3 interface of ouroblob: an HTTP server, on top of any [`Store`].
mod address;
mod answer;
mod auth;
mod body;
mod bucket_settings;
mod buckets;
mod checksum;
mod chunks;
mod clock;
#[allow(dead_code, reason = "what uses it is still to come")]
mod conditions;
mod content;
mod encoding;
mod error;
mod gateway;
mod memory;
mod object;
#[allow(dead_code, reason = "what uses it is still to come")]
mod object_headers;
mod objects;
mod options;
mod payload;
mod request_body;
#[allow(dead_code, reason = "what uses it is still to come")]
mod s3_error;
mod server;
mod signature;
mod store;
mod stream;
mod unsupported;
mod worker;
mod xml;
mod xml_request;

pub use error::Error;
pub use memory::MemoryObjectReader;
pub use memory::MemoryObjectWriter;
pub use memory::MemoryPartWriter;
pub use memory::MemoryStore;
pub use object::Bucket;
pub use object::Condition;
pub use object::Object;
pub use object::ObjectEntry;
pub use object::ObjectList;
pub use object::Part;
pub use object::PartId;
pub use object::PartList;
pub use object::Range;
pub use object::Upload;
pub use object::UploadEntry;
pub use object::UploadList;
pub use object::WriterOptions;
pub use options::AccessKey;
pub use options::ServerOptions;
pub use server::Server;
pub use store::ObjectReader;
pub use store::Store;
pub use store::StoreError;
pub use store::Writer;

#[cfg(test)]
#[path = "tests/client.rs"]
mod client;
