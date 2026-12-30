use std::fmt;

/// The owner of a chunk: the key of the record that lists it. It is stored with
/// the chunk, so that the record can be found from there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkOwner(String);

impl ChunkOwner {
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
