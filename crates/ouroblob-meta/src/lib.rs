//! The cluster state of ouroblob, as a node sees it: which shelves there are,
//! and which node has each of them now.

mod clock;
#[allow(dead_code, reason = "reporting them needs it")]
mod encoding;
mod error;
#[allow(dead_code, reason = "reporting them needs it")]
mod key;
mod memory;
mod meta;
#[cfg(not(compio_sim))]
mod oxia;
mod record;

pub use error::Error;
pub use memory::MemoryMeta;
pub use memory::MemoryStore;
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
