use bytes::Bytes;
use ouroblob_types::Offset;
use ouroblob_types::VolumeId;

use crate::chunk::ALIGN;
use crate::clock::now_ms;
use crate::error::Error;
use crate::format::PAGE;
use crate::new_chunk::ChunkPlace;
use crate::new_chunk::NewChunk;
use crate::new_file::NewFile;
use crate::piece_writer::PieceWriter;
use crate::volume_footer::VolumeFooter;
use crate::volume_header::VolumeHeader;

/// A batch takes no more chunks once it has this many bytes. If a chunk is damaged, the
/// others of its batch may not be found.
const BATCH: u64 = 1024 * 1024;

/// Writes a whole volume with chunks, from [`Reservation::data_writer`].
///
/// It goes past the page cache of the system, so that it doesn't push out what is
/// read. The volume is there only once it is [closed](Self::close). If this is dropped
/// before, nothing stays.
///
/// [`Reservation::data_writer`]: crate::Reservation::data_writer
#[derive(Debug)]
pub struct DataWriter {
    pieces: PieceWriter,
    place: ChunkPlace,
    batch_start: u64,
    chunks: u64,
}

impl DataWriter {
    pub(crate) async fn new(file: NewFile) -> Result<Self, Error> {
        let (shelf, id, created_ms) = (file.shelf().info().uuid, file.id(), now_ms());
        let mut pieces = PieceWriter::new(file);
        pieces.append(&[&VolumeHeader { shelf, id, created_ms }.encode()]).await?;
        let place =
            ChunkPlace { first_of_batch: true, shelf, volume: id, position: 0, written_ms: created_ms };
        Ok(Self { batch_start: pieces.len(), pieces, place, chunks: 0 })
    }

    /// Returns the id that the volume will have.
    pub fn id(&self) -> VolumeId {
        self.place.volume
    }

    /// Adds a chunk, like [`Volume::write`](crate::Volume::write). The offset counts only
    /// once the volume is closed.
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidArgument`] when the owner or the data is too long, or the data
    ///   doesn't match its CRC. The next chunk may still be written.
    /// - [`Error::Io`] when writing this chunk or an earlier one failed.
    /// - [`Error::NotWritable`] when an earlier call failed, or was dropped before it was
    ///   done.
    pub async fn write(&mut self, owner: Bytes, data: Bytes, crc: u32) -> Result<Offset, Error> {
        let chunk = NewChunk::new(owner, data, crc)?;
        if self.pieces.len() - self.batch_start >= BATCH {
            self.pieces.fill_up(PAGE).await?;
            self.batch_start = self.pieces.len();
        }
        let position = self.pieces.len();
        let first_of_batch = position == self.batch_start;
        let head = chunk.head(ChunkPlace { first_of_batch, position, written_ms: now_ms(), ..self.place });
        self.pieces.append(&[&head, &chunk.data, &chunk.owner]).await?;
        self.pieces.fill_up(ALIGN).await?;
        self.chunks += 1;
        Ok(Offset { shelf: self.pieces.shelf().info().id, volume: self.id(), position })
    }

    /// Ends the volume. It is there, closed and on disk, when this returns its length.
    ///
    /// # Errors
    ///
    /// Same as [`write`](Self::write), but for a chunk.
    pub async fn close(self) -> Result<u64, Error> {
        let ChunkPlace { shelf, volume: id, .. } = self.place;
        let end = self.pieces.len();
        let footer = VolumeFooter { shelf, id, closed_ms: now_ms(), chunks: self.chunks, end, parity: None };
        self.pieces.finish(&footer.encode()).await
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/data_writer.rs"]
mod tests;

#[cfg(all(test, compio_sim))]
#[path = "tests/data_writer_sim.rs"]
mod sim_tests;
