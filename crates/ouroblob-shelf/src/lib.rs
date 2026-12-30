//! The shelf of ouroblob: a directory, usually on a disk of its own, that
//! holds volumes.

#[cfg(not(compio_sim))]
mod blocking;
#[allow(dead_code, reason = "reading and writing chunks needs it")]
mod chunk;
mod clock;
mod directory;
mod error;
mod format;
mod shelf;
mod shelf_meta;
#[allow(dead_code, reason = "creating and opening a volume needs it")]
mod volume_header;
#[allow(dead_code, reason = "writing chunks needs it")]
mod volume_writer;

pub use error::Error;
pub use shelf::Shelf;
pub use shelf::ShelfInfo;
pub use shelf::ShelfOptions;
