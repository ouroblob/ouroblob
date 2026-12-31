//! The buckets, objects and uploads of ouroblob, and where their data is.

mod archive;
mod bucket;
mod catalog;
mod check;
mod chunk;
mod encoding;
mod error;
mod expiry;
mod group;
mod implementation;
mod key;
mod list;
mod object;
mod owner;
mod part;
mod piece;
mod record;
mod record_catalog;
mod record_groups;
mod upload;
mod value;
mod walk;

pub use archive::ARCHIVE_FILESYSTEM;
pub use archive::ARCHIVE_FORMAT;
pub use archive::ArchivePlace;
pub use archive::ArchiveRecord;
pub use archive::ArchivedVolume;
pub use archive::Archives;
pub use archive::MAX_MARKS;
pub use catalog::Catalog;
pub use catalog::Condition;
pub use catalog::ObjectPage;
pub use catalog::Read;
pub use catalog::WalkPage;
pub use check::Checks;
pub use check::RunningCheck;
pub use check::ShelfCheck;
pub use error::Error;
pub use expiry::ExpiryRule;
pub use group::GroupRecord;
pub use group::GroupVolume;
pub use group::Groups;
pub use implementation::MemoryCatalog;
#[cfg(not(compio_sim))]
pub use implementation::OxiaCatalog;
pub use owner::ChunkOwner;
pub use owner::ValueOwner;
pub use piece::FoundPiece;
pub use piece::Pieces;
pub use piece::numbered_values;
pub use piece::piece_index;
pub use record::BucketChange;
pub use record::BucketRecord;
pub use record::Chunk;
pub use record::Contents;
pub use record::CorsRule;
pub use record::Headers;
pub use record::NewObject;
pub use record::NewPart;
pub use record::NewUpload;
pub use record::ObjectRecord;
pub use record::PartRecord;
pub use record::PartRef;
pub use record::Upload;
pub use record::UploadRecord;
pub use record_catalog::RecordCatalog;
pub use value::Extent;
pub use value::Holder;
pub use value::Piece;
pub use value::PieceRecord;
pub use value::ValueRecord;

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/random.rs"]
mod random;
