use std::fmt;
use std::str::FromStr;

use ouroblob_types::Uuid;

use crate::Error;
use crate::key;

/// The owner of a chunk: the key of the record that lists it. It is stored with
/// the chunk, so that the record can be found from there.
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

    /// Returns the id of the bucket, if this is an object. A part doesn't tell.
    pub fn bucket(&self) -> Option<Uuid> {
        key::parse_object(&self.0).map(|(bucket, _)| bucket)
    }

    /// Returns it as text, with at most 4096 bytes.
    pub fn as_str(&self) -> &str {
        &self.0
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
        let valid = key::parse_part(text).is_some() || key::parse_object(text).is_some();
        if valid { Ok(Self(text.to_owned())) } else { Err(Error::InvalidOwner(text.to_owned())) }
    }
}

#[cfg(test)]
#[path = "tests/owner.rs"]
mod tests;
