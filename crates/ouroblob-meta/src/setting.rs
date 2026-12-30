use std::fmt::Display;
use std::str::FromStr;

use crate::Error;
use crate::encoding::invalid;
use crate::key;

/// Whether a disk that the cluster doesn't know is registered when a node finds
/// it. If not, the node refuses it.
pub const AUTO_REGISTER_SHELVES: Setting<bool> = Setting { name: "shelf:auto_register", default: true };

/// A setting of the whole cluster. Each has a key of its own, with its value as
/// text, so that people can read and change it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Setting<T> {
    name: &'static str,
    default: T,
}

/// What a setting can hold: anything that can be written as text and read back.
pub trait SettingValue: Copy + Display + FromStr {}

impl<T: Copy + Display + FromStr> SettingValue for T {}

impl<T: SettingValue> Setting<T> {
    pub(crate) fn key(&self) -> String {
        key::setting(self.name)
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
#[path = "tests/setting.rs"]
mod tests;
