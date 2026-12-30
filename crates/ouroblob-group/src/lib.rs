//! Groups of volumes: some have data, and the others parity, from which lost
//! ones are computed.
//!
//! The parity is computed position by position, so any range of a volume can be
//! restored from the same range of others.

mod encoder;
mod error;
mod field;
mod mixer;
mod replica_volumes;
mod restore;
mod restorer;
mod scheme;
mod volume_source;

pub use encoder::Encoder;
pub use error::Error;
pub use replica_volumes::ReplicaVolumes;
pub use restore::restore;
pub use restorer::Restorer;
pub use scheme::Scheme;
pub use volume_source::VolumeSource;
