//! The service of a node: its clients write chunks to its shelves, and read them.
//! At an address of its own, it moves whole volumes for other nodes.

mod exchange;
mod replica;
mod server;
mod slot;

pub use server::Error;
pub use server::Server;
pub use server::ServerOptions;
pub use server::metrics;
