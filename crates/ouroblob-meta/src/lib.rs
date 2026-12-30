//! The cluster state of ouroblob, as a node sees it: which shelves there are,
//! and which node has each of them now.

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

#[cfg(not(compio_sim))]
mod cache;
mod clock;
mod cluster;
mod config;
mod encoding;
mod error;
mod key;
#[cfg(not(compio_sim))]
mod listener;
mod memory;
mod meta;
#[cfg(not(compio_sim))]
#[allow(dead_code, reason = "nothing uses it yet")]
mod meta_cache;
#[cfg(not(compio_sim))]
mod oxia;
mod record;
mod records;

pub use clock::now_ms;
pub use cluster::Cluster;
pub use cluster::Node;
pub use config::AUTO_REGISTER_SHELVES;
pub use config::BUCKET_REPLICAS;
pub use config::ConfigKey;
pub use config::ConfigValue;
pub use config::GROUP_DATA;
pub use config::GROUP_PARITY;
pub use error::Error;
pub use memory::MemoryMeta;
pub use memory::MemoryStore;
pub use memory::WriteFault;
pub use meta::Claim;
pub use meta::Meta;
#[cfg(not(compio_sim))]
pub use oxia::OxiaMeta;
#[cfg(not(compio_sim))]
pub use oxia::OxiaOptions;
pub use record::DiskStats;
pub use record::NewShelf;
pub use record::NodeRecord;
pub use record::NodeStats;
pub use record::ShelfRecord;
pub use record::ShelfState;
pub use record::ShelfStats;
pub use record::ShelfStatus;
pub use records::RecordVersion;
pub use records::Records;
pub use records::StoredRecord;
