//! The S3 interface of ouroblob: an HTTP server, on top of any [`Store`].
#[allow(dead_code, reason = "what uses it is still to come")]
mod address;
#[allow(dead_code, reason = "what uses it is still to come")]
mod answer;
#[allow(dead_code, reason = "what uses it is still to come")]
mod auth;
mod body;
#[allow(dead_code, reason = "what uses it is still to come")]
mod checksum;
#[allow(dead_code, reason = "what uses it is still to come")]
mod chunks;
#[allow(dead_code, reason = "what uses it is still to come")]
mod clock;
#[allow(dead_code, reason = "what uses it is still to come")]
mod content;
#[allow(dead_code, reason = "what uses it is still to come")]
mod encoding;
mod error;
mod gateway;
mod memory;
mod object;
mod options;
#[allow(dead_code, reason = "what uses it is still to come")]
mod payload;
#[allow(dead_code, reason = "what uses it is still to come")]
mod request_body;
#[allow(dead_code, reason = "what uses it is still to come")]
mod s3_error;
mod server;
#[allow(dead_code, reason = "what uses it is still to come")]
mod signature;
mod store;
mod stream;
mod worker;
#[allow(dead_code, reason = "what uses it is still to come")]
mod xml;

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
pub use store::ObjectWriter;
pub use store::PartWriter;
pub use store::Store;
pub use store::StoreError;
