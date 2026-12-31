//! The shelf of ouroblob: a directory, usually on a disk of its own, that
//! holds volumes.
//!
//! A [`Shelf`] is opened once and cloned to every thread that uses it. A
//! [`Volume`] stays on the thread that opened it.

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

mod chunk;
mod direct;
mod directory;
mod error;
#[cfg(not(compio_sim))]
mod file_system;
mod format;
mod lock;
mod shelf;
mod volume;
mod volume_names;
mod volume_parser;
mod volume_writer;

pub use chunk::Chunk;
pub use chunk::ChunkPieces;
pub use chunk::ChunkRange;
pub use direct::DataWriter;
pub use direct::ParityWriter;
pub use direct::RawVolume;
pub use direct::VolumeBuilder;
pub use directory::Directory;
pub use error::Error;
#[cfg(not(compio_sim))]
pub use file_system::FileSystem;
pub use format::VolumeKind;
pub use shelf::Load;
pub use shelf::Reservation;
pub use shelf::Shelf;
pub use shelf::ShelfInfo;
pub use shelf::ShelfOptions;
pub use shelf::Stats;
pub use shelf::VolumeInfo;
pub use volume::Chunks;
pub use volume::Volume;
pub use volume_parser::VolumeParser;

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/random.rs"]
mod random;
