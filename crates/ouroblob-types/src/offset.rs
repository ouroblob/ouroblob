use std::fmt;
use std::str::FromStr;

use crate::ShelfId;
use crate::VolumeId;

/// Where a chunk is, displayed as `shelf:volume:position`. It never changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Offset {
    /// The shelf that has the volume.
    pub shelf: ShelfId,
    /// The volume that has the chunk.
    pub volume: VolumeId,
    /// The byte in the file of the volume where the chunk starts.
    pub position: u64,
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.shelf, self.volume, self.position)
    }
}

/// The text isn't an offset such as `1:3:4096`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is not an offset, such as 1:3:4096")]
pub struct ParseOffsetError(String);

impl FromStr for Offset {
    type Err = ParseOffsetError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let parse = || {
            let mut numbers = text.split(':').map(|part| part.parse::<u64>().ok());
            let offset = Self {
                shelf: ShelfId::new(numbers.next()??),
                volume: VolumeId::new(numbers.next()??),
                position: numbers.next()??,
            };
            numbers.next().is_none().then_some(offset)
        };
        parse().ok_or_else(|| ParseOffsetError(text.into()))
    }
}

#[cfg(test)]
#[path = "tests/offset.rs"]
mod tests;
