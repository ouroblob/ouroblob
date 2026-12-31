//! An Oxia server for tests, in a container. Only tests may depend on it.

mod secured;
mod server;

pub use secured::Secured;
pub use secured::secured;
pub use server::address;
