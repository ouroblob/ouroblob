//! The buckets, objects and uploads of ouroblob, and where their data is.

mod record;

pub use record::BucketRecord;
pub use record::Chunk;
pub use record::Contents;
pub use record::Headers;
pub use record::NewObject;
pub use record::NewPart;
pub use record::NewUpload;
pub use record::ObjectRecord;
pub use record::PartRecord;
pub use record::PartRef;
pub use record::Upload;
pub use record::UploadRecord;
