//! The cluster state of ouroblob, as a node sees it: which shelves there are,
//! and which node has each of them now.

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

mod clock;
mod cluster;
mod config;
mod encoding;
mod error;
mod format;
mod key;
mod keys;
mod keys_memory;
#[cfg(not(compio_sim))]
mod keys_oxia;
mod marks;
mod memory;
mod meta;
mod meta_cache;
mod namespaces;
#[cfg(not(compio_sim))]
mod oxia;
mod record;
mod records;
mod zones;

pub use clock::now_ms;
pub use cluster::Cluster;
pub use cluster::Node;
pub use config::AUTO_REGISTER_SHELVES;
pub use config::BUCKET_REPLICAS;
pub use config::CLUSTER_FORMAT;
pub use config::ConfigKey;
pub use config::ConfigValue;
pub use config::GROUP_DATA;
pub use config::GROUP_PARITY;
pub use config::VALUE_REPLICAS;
pub use error::Error;
pub use format::DRAINED_FORMAT;
pub use format::FORMAT;
pub use format::keep_unknown;
pub use format::read_record;
pub use format::with_format;
pub use key::EVEN_GUARDS;
pub use key::GUARD_COUNT;
pub use key::GUARDS;
pub use keys::Deleted;
pub use keys::Expected;
pub use keys::HIDDEN;
pub use keys::KeyChange;
pub use keys::KeyOrder;
pub use keys::KeyPlace;
pub use keys::KeyPut;
pub use keys::KeyRecord;
pub use keys::KeyVersion;
pub use keys::Keys;
pub use keys::Nearest;
pub use keys::PIECES;
pub use keys_memory::KeyFault;
pub use keys_memory::MemoryKeys;
pub use keys_memory::MemoryNamespace;
#[cfg(not(compio_sim))]
pub use keys_oxia::OxiaKeys;
pub use marks::ClosedNamespace;
pub use marks::GiveUp;
pub use marks::GivenUp;
pub use marks::guard_keys;
pub use marks::marks_renew;
pub use marks::namespace_adopt;
pub use marks::namespace_give_up;
pub use marks::namespace_given_up;
pub use marks::namespace_open;
pub use marks::namespace_stay;
pub use marks::namespace_take_back;
pub use marks::namespaces_closed;
pub use memory::MemoryMeta;
pub use memory::MemoryStore;
pub use memory::StoreSnapshot;
pub use memory::WriteFault;
pub use meta::Claim;
pub use meta::Meta;
pub use meta_cache::MetaCache;
pub use namespaces::Namespaces;
#[cfg(not(compio_sim))]
pub use oxia::OxiaMeta;
#[cfg(not(compio_sim))]
pub use oxia::OxiaOptions;
#[cfg(not(compio_sim))]
pub use oxia::OxiaTls;
#[cfg(not(compio_sim))]
pub use oxia::OxiaToken;
pub use record::CompactorStats;
pub use record::DiskStats;
pub use record::NewShelf;
pub use record::NodeRecord;
pub use record::NodeStats;
pub use record::ShelfRecord;
pub use record::ShelfRecords;
pub use record::ShelfState;
pub use record::ShelfStats;
pub use record::ShelfStatus;
pub use records::RecordVersion;
pub use records::Records;
pub use records::StoredRecord;
pub use records::shelf_sequence_keep;
pub use zones::Zones;

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/random.rs"]
mod random;
