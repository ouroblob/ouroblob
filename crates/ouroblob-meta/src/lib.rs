//! The cluster state of ouroblob, as a node sees it: which shelves there are,
//! and which node has each of them now.

#[cfg(not(compio_sim))]
#[allow(dead_code, reason = "nobody reads through it")]
mod cache;
mod clock;
mod config;
mod encoding;
mod error;
mod key;
#[cfg(not(compio_sim))]
#[allow(dead_code, reason = "nobody has a cache")]
mod listener;
mod memory;
mod meta;
#[cfg(not(compio_sim))]
mod oxia;
mod record;

pub use config::AUTO_REGISTER_SHELVES;
pub use config::ConfigKey;
pub use config::ConfigValue;
pub use error::Error;
pub use memory::MemoryMeta;
pub use memory::MemoryStore;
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
