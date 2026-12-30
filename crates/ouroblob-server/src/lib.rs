//! The service of a node: its clients write chunks to its shelves, and read them.

mod closer;
mod error;
mod open_volume;
mod options;
mod server;
mod service;
mod slot;
mod slot_reader;
mod slot_writer;

pub use error::Error;
pub use options::ServerOptions;
pub use server::Server;
