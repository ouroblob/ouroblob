use std::fmt;

/// Identifies a volume. An id is never used again for another volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VolumeId(u64);

impl VolumeId {
    /// Makes the id with the given number.
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// Returns the number of the id.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for VolumeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

#[cfg(test)]
#[path = "tests/id.rs"]
mod tests;
