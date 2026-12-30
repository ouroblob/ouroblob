//! Stores objects in ouroblob, and reads them.

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

mod buffer_budget;
mod chunk_reader;
mod chunk_restore;
mod chunk_source;
mod chunk_write;
mod chunk_writer;
mod client;
#[cfg(not(compio_sim))]
mod connect;
mod copies;
mod copy_reader;
mod error;
mod health;
mod late_copies;
mod node_stream;
mod nodes;
mod object;
mod object_reader;
mod object_writer;
mod options;
mod part_writer;
mod picker;
mod read_plan;
mod uploads;

pub use buffer_budget::BufferBudget;
pub use buffer_budget::memory;
pub use client::Client;
#[cfg(not(compio_sim))]
pub use connect::ClientOptions;
#[cfg(not(compio_sim))]
pub use connect::OxiaClient;
pub use error::Error;
pub use object::Bucket;
pub use object::Object;
pub use object::ObjectList;
pub use object::Part;
pub use object::Upload;
pub use object::UploadEntry;
pub use object_reader::ObjectReader;
pub use object_writer::ObjectWriter;
pub use options::ByteRange;
pub use options::Condition;
pub use options::ReaderOptions;
pub use options::UploadOptions;
pub use options::WriterOptions;
pub use ouroblob_catalog::Error as CatalogError;
pub use ouroblob_catalog::Headers;
pub use ouroblob_catalog::PartRef;
pub use ouroblob_meta::Error as MetaError;
pub use ouroblob_types::Uuid;
pub use part_writer::PartWriter;
