//! The shelf of ouroblob: a directory, usually on a disk of its own, that
//! holds volumes.
//!
//! A [`Shelf`] is opened once and cloned to every thread that uses it. A
//! [`Volume`] stays on the thread that opened it.

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

mod chunk;
mod chunk_pieces;
mod clock;
mod data_writer;
mod direct;
mod directory;
mod error;
#[cfg(not(compio_sim))]
mod file_system;
mod format;
mod health;
mod lock;
mod new_chunk;
mod new_file;
mod parity_writer;
mod piece_writer;
mod raw_volume;
mod shelf;
mod shelf_meta;
mod shelf_uuid;
mod space;
mod volume;
mod volume_chunks;
mod volume_footer;
mod volume_header;
mod volume_kind;
mod volume_names;
mod volume_parser;
mod volume_reader;
mod volume_writer;

pub use chunk_pieces::ChunkPieces;
pub use data_writer::DataWriter;
pub use directory::Directory;
pub use error::Error;
#[cfg(not(compio_sim))]
pub use file_system::FileSystem;
pub use parity_writer::ParityWriter;
pub use raw_volume::RawVolume;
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
pub use volume_kind::VolumeKind;
pub use volume_parser::VolumeParser;

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/random.rs"]
mod random;
