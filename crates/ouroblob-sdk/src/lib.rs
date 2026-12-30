//! Stores objects in ouroblob, and reads them.

mod error;
#[allow(dead_code, reason = "what uses it is still to come")]
mod object;
#[allow(dead_code, reason = "what uses it is still to come")]
mod options;
#[allow(dead_code, reason = "what uses it is still to come")]
mod picker;

pub use error::Error;
pub use object::Bucket;
pub use object::Object;
pub use object::ObjectList;
pub use object::Part;
pub use object::Upload;
pub use object::UploadEntry;
pub use options::Condition;
pub use options::WriterOptions;
pub use ouroblob_catalog::Headers;
pub use ouroblob_types::Uuid;
