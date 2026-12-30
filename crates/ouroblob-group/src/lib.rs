//! Groups of volumes: some have data, and the others parity, from which lost
//! ones are computed.
//!
//! The parity is computed position by position, so any range of a volume can be
//! restored from the same range of others.

mod error;
mod scheme;

pub use error::Error;
pub use scheme::Scheme;
