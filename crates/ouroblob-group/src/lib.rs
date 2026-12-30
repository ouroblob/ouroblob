//! Groups of volumes: some have data, and the others parity, from which lost
//! ones are computed.
//!
//! The parity is computed position by position, so any range of a volume can be
//! restored from the same range of others.

mod encoder;
mod error;
mod field;
mod mixer;
mod restorer;
mod scheme;

pub use encoder::Encoder;
pub use error::Error;
pub use restorer::Restorer;
pub use scheme::Scheme;
