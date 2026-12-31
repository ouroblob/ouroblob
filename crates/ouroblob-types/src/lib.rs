//! The types that the crates of ouroblob share.

mod crc;
mod disk;
mod id;
mod offset;
mod time;

pub use crc::crc32c;
pub use disk::Disk;
pub use id::NodeId;
pub use id::ShelfId;
pub use id::VolumeId;
pub use offset::Offset;
pub use offset::ParseOffsetError;
pub use time::MAX_WRITE_TIME;
pub use time::Stopwatch;
pub use uuid::Uuid;

/// Chunks with no more data than this are small. They have a part of all that is limited for
/// themselves, so that they never wait for large ones. Clients that are short of memory cut
/// large objects into chunks of 1 MiB, which must not count as small.
pub const SMALL_CHUNK: usize = 512 << 10;
