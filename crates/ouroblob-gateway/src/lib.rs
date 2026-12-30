//! The S3 interface of ouroblob: an HTTP server, on top of any [`Store`].
mod address;
mod answer;
mod auth;
mod background;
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
mod object;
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
mod steady_writer;
mod store;
mod unsupported;
mod upload_lists;
mod upload_sum;
mod uploads;
mod xml;

pub use object::Bucket;
pub use object::Condition;
pub use object::Object;
pub use object::ObjectEntry;
pub use object::ObjectList;
pub use object::ObjectPart;
pub use object::Part;
pub use object::PartId;
pub use object::PartList;
pub use object::Range;
pub use object::Upload;
pub use object::UploadEntry;
pub use object::UploadList;
pub use object::WriterOptions;
pub use sdk_store::SdkObjectReader;
pub use server::AccessKey;
pub use server::Error;
pub use server::Server;
pub use server::ServerOptions;
pub use store::ObjectReader;
pub use store::Store;
pub use store::StoreError;
pub use store::Writer;

#[cfg(test)]
#[path = "tests/client.rs"]
mod client;
