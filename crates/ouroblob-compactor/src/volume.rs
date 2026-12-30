use std::fmt;

use bytes::Bytes;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

/// Tells a volume from all others of the cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VolumeKey {
    /// The shelf that has it.
    pub shelf: ShelfId,
    /// Its id in the shelf.
    pub volume: VolumeId,
}

impl fmt::Display for VolumeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.shelf, self.volume)
    }
}

impl From<Offset> for VolumeKey {
    fn from(offset: Offset) -> Self {
        Self { shelf: offset.shelf, volume: offset.volume }
    }
}

/// What a volume has in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumeKind {
    /// Chunks.
    Data,
    /// What restores other volumes of its group.
    Parity,
}

/// What a node says about a volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VolumeInfo {
    /// Which one it is.
    pub key: VolumeKey,
    /// What it has.
    pub kind: VolumeKind,
    /// The size of its file.
    pub length: u64,
    /// Since when nobody writes to it any more, in milliseconds since 1970. Nothing if
    /// somebody still may, or if the node can't tell.
    pub closed_ms: Option<u64>,
    /// Whether nobody has ended it properly, as after a crash, or the node can't read it.
    /// Chunks that were confirmed can be missing then.
    pub is_abandoned: bool,
}

/// A chunk that a node has found in a volume.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedChunk {
    /// Where it is.
    pub offset: Offset,
    /// The number of bytes in it.
    pub length: u64,
    /// Whose it is, as it was written.
    pub owner: Bytes,
}
