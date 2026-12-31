use std::fmt;
use std::str::FromStr;

use ouroblob_types::Uuid;

use crate::Error;
use crate::key;

/// The owner of a chunk: the key of the record that lists it. It is stored with
/// the chunk, so that the record can be found from there.
///
/// That of a value isn't a key itself, but tells which one it is: see [`ValueOwner`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkOwner(String);

impl ChunkOwner {
    /// Returns the owner of the chunks of an object that isn't from an upload. `bucket` is
    /// the id of the bucket.
    ///
    /// # Errors
    ///
    /// When the name is not allowed.
    pub fn object(bucket: Uuid, name: &str) -> Result<Self, Error> {
        key::object(bucket, name).map(Self)
    }

    /// Returns the owner of the chunks of a part.
    ///
    /// # Errors
    ///
    /// When the number is not allowed.
    pub fn part(upload: Uuid, number: u32) -> Result<Self, Error> {
        key::part(upload, number).map(Self)
    }

    /// Returns the owner of a chunk with data of a value.
    ///
    /// # Errors
    ///
    /// When there are too many pieces, or the key and the partition are too long.
    pub fn value(owner: &ValueOwner<'_>) -> Result<Self, Error> {
        let ValueOwner { namespace, pieces, partition, key, is_numbered } = owner;
        let pieces = pieces.iter().map(Uuid::to_string).collect::<Vec<_>>().join(",");
        let length = partition.map_or_else(|| "-".to_owned(), |partition| partition.len().to_string());
        let kind = if *is_numbered { NUMBERED } else { VALUES };
        let text = format!("{kind}{namespace}:{pieces}:{length}:{}{key}", partition.unwrap_or_default());
        if text.len() > MAX_OWNER { Err(Error::KeyTooLong { most: MAX_OWNER }) } else { Ok(Self(text)) }
    }

    /// Returns what it says if it is that of a value.
    pub fn as_value(&self) -> Option<ValueOwner<'_>> {
        ValueOwner::parse(&self.0)
    }

    /// Returns the id of the bucket, if this is an object. A value has none. A part doesn't tell.
    pub fn bucket(&self) -> Option<Uuid> {
        key::parse_object(&self.0).map(|(bucket, _)| bucket)
    }

    /// Returns it as text, with at most 4096 bytes.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What the owners of values start with, and of those whose keys get numbers. No key of a record
/// does.
const VALUES: &str = "value:";
const NUMBERED: &str = "numbered:";
/// The longest owner that a node takes.
const MAX_OWNER: usize = 4096;

/// Where to look for the record that lists a chunk of a value.
///
/// All that comes after the last field is taken as a part of the key, so nothing can ever be added
/// there: whoever needs more takes another start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValueOwner<'a> {
    /// The id of the namespace of the key. Another one that gets the same name has another id.
    pub namespace: Uuid,
    /// The pieces that have data in the chunk, at least one. It is used as long as one of them is.
    pub pieces: Vec<Uuid>,
    /// The partition that the key was written with.
    pub partition: Option<&'a str>,
    /// The key.
    pub key: &'a str,
    /// Whether the key was still to get numbers, and is without them here. Its record is found by
    /// a piece then, in the index [`PIECES`](ouroblob_meta::PIECES).
    pub is_numbered: bool,
}

impl<'a> ValueOwner<'a> {
    fn parse(text: &'a str) -> Option<Self> {
        let numbered = text.strip_prefix(NUMBERED);
        let is_numbered = numbered.is_some();
        let mut fields = numbered.or_else(|| text.strip_prefix(VALUES))?.splitn(4, ':');
        let namespace = fields.next()?.parse().ok()?;
        let pieces = fields.next()?.split(',').map(|piece| piece.parse().ok()).collect::<Option<_>>()?;
        let (length, rest) = (fields.next()?, fields.next()?);
        let (partition, key) = match length {
            "-" => (None, rest),
            length => rest.split_at_checked(length.parse().ok()?).map(|(first, key)| (Some(first), key))?,
        };
        Some(Self { namespace, pieces, partition, key, is_numbered })
    }
}

impl fmt::Display for ChunkOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for ChunkOwner {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let is_value = ValueOwner::parse(text).is_some();
        let valid = is_value || key::parse_part(text).is_some() || key::parse_object(text).is_some();
        if valid { Ok(Self(text.to_owned())) } else { Err(Error::InvalidOwner(text.to_owned())) }
    }
}

#[cfg(test)]
#[path = "tests/owner.rs"]
mod tests;
