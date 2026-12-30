//! The S3 interface of ouroblob: an HTTP server, on top of any [`Store`].
mod address;
mod answer;
mod auth;
mod body;
mod bucket_settings;
mod buckets;
mod checksum;
mod chunks;
mod conditions;
mod copy;
mod delete_objects;
mod encoding;
mod gateway;
mod late;
mod list;
#[cfg(test)]
mod memory;
mod object_get;
mod object_headers;
mod object_settings;
mod objects;
mod part_get;
mod payload;
mod request_body;
mod s3_error;
mod sdk_object;
mod sdk_store;
mod server;
mod steady_store;
mod store;
mod unsupported;
mod upload_lists;
mod upload_sum;
mod uploads;
mod xml;

pub use sdk_store::SdkObjectReader;
pub use server::AccessKey;
pub use server::Error;
pub use server::Server;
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
