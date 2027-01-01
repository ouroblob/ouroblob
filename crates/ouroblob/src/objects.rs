//! What stores objects in buckets, for the S3 gateway. It isn't part of the public API.

pub use crate::buffer_budget::BufferBudget;
pub use crate::buffer_budget::memory;
pub use crate::client::Client;
#[cfg(not(compio_sim))]
pub use crate::connect::ClientOptions;
#[cfg(not(compio_sim))]
pub use crate::connect::OxiaClient;
pub use crate::error::Error;
pub use crate::object::Bucket;
pub use crate::object::ByteRange;
pub use crate::object::Condition;
pub use crate::object::Object;
pub use crate::object::ObjectList;
pub use crate::object::Part;
pub use crate::object::ReaderOptions;
pub use crate::object::Upload;
pub use crate::object::UploadEntry;
pub use crate::object::UploadOptions;
pub use crate::object::WriterOptions;
pub use crate::object_reader::ObjectReader;
pub use crate::object_writer::ObjectWriter;
pub use crate::object_writer::PartWriter;
pub use ouroblob_archive::BucketOptions;
pub use ouroblob_archive::Error as ArchiveError;
pub use ouroblob_catalog::BucketChange;
pub use ouroblob_catalog::CorsRule;
pub use ouroblob_catalog::Error as CatalogError;
pub use ouroblob_catalog::ExpiryRule;
pub use ouroblob_catalog::Headers;
pub use ouroblob_catalog::PartRef;
pub use ouroblob_meta::Error as MetaError;
pub use ouroblob_types::Uuid;
