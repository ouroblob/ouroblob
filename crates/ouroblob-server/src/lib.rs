//! The service of a node: its clients write chunks to its shelves, and read them.
//! At an address of its own, it moves whole volumes for other nodes.

mod closer;
mod error;
mod open_volume;
mod options;
mod replica_read;
mod replica_service;
mod replica_slot;
mod replica_slots;
mod replica_write;
mod server;
mod service;
mod slot;
mod slot_reader;
mod slot_writer;

pub use error::Error;
pub use options::ServerOptions;
pub use server::Server;
