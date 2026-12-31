//! What nodes do for the compactor.

use std::fmt;
use std::ops::Range;

use bytes::Bytes;
use futures_util::stream::LocalBoxStream;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::Error;

/// What the nodes do for the compactor. No call takes forever, whatever happens to a
/// node.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Nodes {
    /// Writes a volume.
    type Writer: VolumeWriter;

    /// Returns the volumes of a shelf.
    ///
    /// # Errors
    ///
    /// When no node has the shelf, or its node fails.
    async fn volume_list(&self, shelf: ShelfId) -> Result<VolumeList, Error>;

    /// Goes through the chunks of a volume that nobody writes to any more, in their
    /// order. If it ends without an error, these were all.
    fn chunk_list(&self, volume: VolumeKey) -> LocalBoxStream<'_, Result<ListedChunk, Error>>;

    /// Moves a volume to the trash of its shelf. One that is gone already is fine.
    ///
    /// # Errors
    ///
    /// When no node has the shelf, or its node fails. It may be done all the same.
    async fn volume_delete(&self, volume: VolumeKey) -> Result<(), Error>;

    /// Reads a chunk whose data has this CRC32C, and checks it.
    ///
    /// # Errors
    ///
    /// When no node has the shelf, its node fails, or the chunk is damaged or is another
    /// one.
    async fn chunk_read(&self, offset: Offset, crc32c: u32) -> Result<Bytes, Error>;

    /// Writes a chunk to a node, and returns where it is. It is on disk then. If it
    /// `frees_space` in the end, it may go to a disk that is full for users.
    ///
    /// # Errors
    ///
    /// When the node fails. The chunk may be there all the same, and nobody knows it.
    async fn chunk_write(
        &self,
        node: NodeId,
        owner: Bytes,
        data: Bytes,
        frees_space: bool,
    ) -> Result<Offset, Error>;

    /// Starts to write a whole volume of about that length to a node. If it `frees_space` in the
    /// end, it may go to a disk that is full for users.
    ///
    /// # Errors
    ///
    /// When the node fails or has no room.
    async fn volume_create(
        &self,
        node: NodeId,
        kind: VolumeKind,
        length: u64,
        frees_space: bool,
    ) -> Result<Self::Writer, Error>;

    /// Reads a range of the bytes of a volume that nobody writes to any more. Behind its
    /// end there are zeros, so the result is as long as the range. Of a volume with parity,
    /// these are the bytes that were written to it.
    ///
    /// # Errors
    ///
    /// When no node has the shelf, or its node fails.
    async fn volume_read(&self, volume: VolumeKey, range: Range<u64>) -> Result<Bytes, Error>;

    /// Compares up to [`MAX_CHECKS`] copies on a shelf with what they should be, without reading
    /// their data. Returns the state of each. It may stop early, and then the others are
    /// [`CopyState::NotChecked`].
    ///
    /// # Errors
    ///
    /// When no node has the shelf, or its node fails.
    async fn chunk_check(&self, shelf: ShelfId, copies: &[ExpectedCopy]) -> Result<Vec<CopyState>, Error>;

    /// Returns what the clock of a node says, in milliseconds since 1970.
    ///
    /// # Errors
    ///
    /// When the node fails, or is of a version that doesn't say it.
    async fn clock(&self, node: NodeId) -> Result<u64, Error>;
}

/// The most copies that a node compares for one call.
pub const MAX_CHECKS: usize = 1024;

/// A copy of a chunk, as the catalog lists it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpectedCopy {
    /// Where it should be.
    pub offset: Offset,
    /// The CRC32C of its data.
    pub crc32c: u32,
}

/// What a node has found where a copy should be.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CopyState {
    /// Nobody knows.
    #[default]
    NotChecked,
    /// Its header is what it should be.
    Same,
    /// Its header is damaged.
    Damaged,
    /// Another chunk is there.
    Other,
    /// No chunk is there, or the volume is gone, although the disk works.
    Missing,
    /// The disk can't read it.
    Unreadable,
}

/// Writes a volume, which is there only once it is closed. If this is dropped before,
/// nothing stays.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait VolumeWriter {
    /// Returns which volume it will be.
    fn volume(&self) -> VolumeKey;

    /// Adds a chunk to a volume with data, and returns where it will be.
    ///
    /// # Errors
    ///
    /// When the node fails.
    async fn chunk_write(&mut self, owner: Bytes, data: Bytes) -> Result<Offset, Error>;

    /// Adds bytes to a volume with parity.
    ///
    /// # Errors
    ///
    /// When the node fails.
    async fn bytes_write(&mut self, data: Bytes) -> Result<(), Error>;

    /// Ends the volume, and returns the length of its file. It is there and on disk then.
    ///
    /// # Errors
    ///
    /// When the node fails. The volume may be there all the same.
    async fn close(self) -> Result<u64, Error>;
}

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

/// What a node says about a shelf.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VolumeList {
    /// All volumes that are there.
    pub volumes: Vec<VolumeInfo>,
    /// Whether these are all that there ever will be, as the shelf should become empty and
    /// the node knows it.
    pub is_closed: bool,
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
