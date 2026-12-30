use std::ops::Range;

use bytes::Bytes;
use futures_util::stream::LocalBoxStream;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

use crate::Error;
use crate::ListedChunk;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;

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
    async fn volume_list(&self, shelf: ShelfId) -> Result<Vec<VolumeInfo>, Error>;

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

    /// Writes a chunk to a node, and returns where it is. It is on disk then.
    ///
    /// # Errors
    ///
    /// When the node fails. The chunk may be there all the same, and nobody knows it.
    async fn chunk_write(&self, node: NodeId, owner: Bytes, data: Bytes) -> Result<Offset, Error>;

    /// Starts to write a whole volume of about that length to a node.
    ///
    /// # Errors
    ///
    /// When the node fails or has no room.
    async fn volume_create(&self, node: NodeId, kind: VolumeKind, length: u64)
    -> Result<Self::Writer, Error>;

    /// Reads a range of the bytes of a volume that nobody writes to any more. Behind its
    /// end there are zeros, so the result is as long as the range. Of a volume with parity,
    /// these are the bytes that were written to it.
    ///
    /// # Errors
    ///
    /// When no node has the shelf, or its node fails.
    async fn volume_read(&self, volume: VolumeKey, range: Range<u64>) -> Result<Bytes, Error>;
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
