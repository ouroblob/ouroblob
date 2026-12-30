//! The S3 interface of ouroblob: an HTTP server.

mod object;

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
