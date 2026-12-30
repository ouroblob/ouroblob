//! Groups of volumes: some have data, and the others parity, from which lost
//! ones are computed.
//!
//! The parity is computed position by position, so any range of a volume can be
//! restored from the same range of others.

mod error;
mod parity;
mod replica_volumes;
mod restore;
mod volume_source;

pub use error::Error;
pub use parity::Encoder;
pub use parity::Restorer;
pub use parity::Scheme;
pub use replica_volumes::ReplicaVolumes;
pub use restore::restore;
pub use volume_source::VolumeSource;
