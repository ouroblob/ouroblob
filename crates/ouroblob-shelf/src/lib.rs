//! The shelf of ouroblob: a directory, usually on a disk of its own, that
//! holds volumes.

#[cfg(not(compio_sim))]
mod blocking;
#[allow(dead_code, reason = "opening a shelf needs it")]
mod directory;
mod error;
mod format;
#[allow(dead_code, reason = "opening a shelf needs it")]
mod shelf_meta;

pub use error::Error;
