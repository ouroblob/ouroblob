//! The shelf of ouroblob: a directory, usually on a disk of its own, that
//! holds volumes.
//!
//! A [`Shelf`] is opened once and cloned to every thread that uses it. A
//! [`Volume`] stays on the thread that opened it.

#[cfg(not(compio_sim))]
mod blocking;
mod chunk;
mod clock;
mod direct;
mod directory;
mod error;
#[cfg(not(compio_sim))]
mod file_system;
mod format;
mod health;
mod lock;
mod new_chunk;
#[expect(dead_code, reason = "the next patch uses it")]
mod new_file;
#[expect(dead_code, reason = "the next patch uses it")]
mod piece_writer;
mod shelf;
mod shelf_meta;
mod shelf_uuid;
mod space;
mod volume;
mod volume_chunks;
mod volume_footer;
mod volume_header;
mod volume_reader;
mod volume_writer;

pub use error::Error;
#[cfg(not(compio_sim))]
pub use file_system::FileSystem;
pub use shelf::Load;
pub use shelf::Reservation;
pub use shelf::Shelf;
pub use shelf::ShelfInfo;
pub use shelf::ShelfOptions;
pub use shelf::Stats;
pub use shelf::VolumeInfo;
pub use volume::Volume;
pub use volume_chunks::Chunk;
pub use volume_chunks::Chunks;
