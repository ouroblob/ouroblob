use std::fmt::Display;
use std::num::NonZeroU32;
use std::str::FromStr;

use crate::Error;
use crate::encoding::invalid;
use crate::format::FORMAT;
use crate::key;

/// Whether a disk that the cluster doesn't know is registered when a node finds
/// it. If not, the node refuses it.
pub const AUTO_REGISTER_SHELVES: ConfigKey<bool> = ConfigKey { name: "shelf:auto_register", default: true };

/// How many copies the chunks of a new bucket have. Buckets that are there
/// already keep theirs.
pub const BUCKET_REPLICAS: ConfigKey<NonZeroU32> =
    ConfigKey { name: "bucket:replicas", default: NonZeroU32::new(3).expect("not zero") };

/// How many copies the chunks of all values of users have, also of those that are there already.
pub const VALUE_REPLICAS: ConfigKey<NonZeroU32> =
    ConfigKey { name: "value:replicas", default: NonZeroU32::new(3).expect("not zero") };

/// How many volumes with data each group has. Data that is old goes into groups, where
/// lost volumes are restored from others instead of copies.
pub const GROUP_DATA: ConfigKey<NonZeroU32> =
    ConfigKey { name: "group:data", default: NonZeroU32::new(4).expect("not zero") };

/// How many volumes with parity each group has: as many can be lost. With 0, there are
/// no groups.
pub const GROUP_PARITY: ConfigKey<u32> = ConfigKey { name: "group:parity", default: 2 };

/// The format of what the cluster has stored. Only versions that know it can be a part of it, so
/// it goes up only once no older one is left.
pub const CLUSTER_FORMAT: ConfigKey<u32> = ConfigKey { name: "format", default: FORMAT };

/// Returns the keys of all configs with their defaults.
pub(crate) fn defaults() -> [(String, String); 6] {
    [
        (AUTO_REGISTER_SHELVES.key(), AUTO_REGISTER_SHELVES.encode_default()),
        (BUCKET_REPLICAS.key(), BUCKET_REPLICAS.encode_default()),
        (VALUE_REPLICAS.key(), VALUE_REPLICAS.encode_default()),
        (GROUP_DATA.key(), GROUP_DATA.encode_default()),
        (GROUP_PARITY.key(), GROUP_PARITY.encode_default()),
        (CLUSTER_FORMAT.key(), CLUSTER_FORMAT.encode_default()),
    ]
}

/// A config of the whole cluster. Each has a key of its own, with its value as
/// text, so that people can read and change it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfigKey<T> {
    name: &'static str,
    default: T,
}

/// What a config can hold: anything that can be written as text and read back.
pub trait ConfigValue: Copy + Display + FromStr {}

impl<T: Copy + Display + FromStr> ConfigValue for T {}

impl<T: ConfigValue> ConfigKey<T> {
    pub(crate) fn key(&self) -> String {
        key::config(self.name)
    }

    /// Returns the value to write when nobody has set it.
    pub(crate) fn encode_default(&self) -> String {
        self.default.to_string()
    }

    /// Reads the value that the store has for it.
    pub(crate) fn decode(&self, value: Option<&[u8]>) -> Result<T, Error> {
        let Some(value) = value else {
            return Ok(self.default);
        };
        let text = String::from_utf8_lossy(value);
        text.trim().parse().map_err(|_| invalid(&self.key(), format!("{text:?} is no value for it")))
    }
}

#[cfg(test)]
#[path = "tests/config.rs"]
mod tests;
