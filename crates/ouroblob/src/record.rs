use std::collections::BTreeMap;
use std::time::SystemTime;

use ouroblob_catalog::ValueRecord;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::KeyVersion;

use crate::Result;
use crate::ValueStream;
use crate::object::time;

/// What users say about a value: names, each with a text.
pub type Attributes = BTreeMap<String, String>;

/// What a write has made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutResult {
    /// The key, with its numbers if it got some.
    pub key: String,
    /// The new version.
    pub version: Version,
}

/// A value that was found. Its data only comes once it is read.
#[derive(Debug)]
pub struct GetResult {
    /// What is known about it.
    pub record: Record,
    /// Its data.
    pub value: ValueStream,
}

/// What is known about a value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// Its key.
    pub key: String,
    /// Which one it is of those that the key has had.
    pub version: Version,
    /// How many bytes it has.
    pub size: u64,
    /// What its user says about it.
    pub attributes: Attributes,
    /// Its key in the index that it was found by.
    pub index_key: Option<String>,
}

/// Tells a write of a key from all others, and when it was. Only users make new versions: what
/// ouroblob does with the data by itself doesn't count.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    /// Another one for each write, for [`if_version`](crate::Put::if_version).
    pub id: i64,
    /// How often the key was written since it was created.
    pub modifications: i64,
    /// When it was created.
    pub created: SystemTime,
    /// When this version was written.
    pub modified: SystemTime,
    /// The session that it goes away with, if it is ephemeral.
    pub session: Option<i64>,
    /// Which client has that session.
    pub identity: Option<String>,
}

impl From<KeyVersion> for Version {
    fn from(version: KeyVersion) -> Self {
        let KeyVersion { id, modifications, created_ms, modified_ms, session, identity } = version;
        Self { id, modifications, created: time(created_ms), modified: time(modified_ms), session, identity }
    }
}

impl Record {
    /// Reads what is stored under a key.
    pub(crate) fn read(found: KeyRecord) -> Result<(Self, ValueRecord)> {
        let KeyRecord { key, value, version, index_key } = found;
        let value = ValueRecord::decode(&key, &value)?;
        let (size, attributes) = (value.size(), value.attributes.clone());
        Ok((Self { key, version: version.into(), size, attributes, index_key }, value))
    }
}
