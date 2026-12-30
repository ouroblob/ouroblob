//! Stores objects in ouroblob, and reads them.

#[allow(dead_code, reason = "what uses it is still to come")]
mod object;

pub use object::Bucket;
pub use object::Object;
pub use object::ObjectList;
pub use object::Part;
pub use object::Upload;
pub use object::UploadEntry;
pub use ouroblob_catalog::Headers;
pub use ouroblob_types::Uuid;
