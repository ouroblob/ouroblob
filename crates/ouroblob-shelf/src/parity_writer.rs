use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk::BLOCK;
use crate::clock::now_ms;
use crate::error::Error;
use crate::format::PAGE;
use crate::new_file::NewFile;
use crate::piece_writer::PieceWriter;
use crate::volume_footer::VolumeFooter;
use crate::volume_header::VolumeHeader;

/// Writes a volume with parity, from [`Reservation::parity_writer`].
///
/// Like a [`DataWriter`](crate::DataWriter), it goes past the page cache, and leaves
/// nothing if it is dropped. The file has a page as its header, the bytes, on pages of
/// their own a CRC32C of each 64 KiB of them, and a page as its footer.
///
/// [`Reservation::parity_writer`]: crate::Reservation::parity_writer
#[derive(Debug)]
pub struct ParityWriter {
    pieces: PieceWriter,
    shelf: Uuid,
    id: VolumeId,
    len: u64,
    /// The CRCs of the blocks that are full.
    crcs: Vec<u8>,
    /// The CRC of the one that isn't.
    crc: u32,
}

impl ParityWriter {
    pub(crate) async fn new(file: NewFile) -> Result<Self, Error> {
        let (shelf, id, created_ms) = (file.shelf().info().uuid, file.id(), now_ms());
        let mut pieces = PieceWriter::new(file);
        pieces.append(&[&VolumeHeader { shelf, id, created_ms }.encode_for_parity()]).await?;
        Ok(Self { pieces, shelf, id, len: 0, crcs: Vec::new(), crc: 0 })
    }

    /// Returns the id that the volume will have.
    pub fn id(&self) -> VolumeId {
        self.id
    }

    /// Adds the next bytes.
    ///
    /// # Errors
    ///
    /// - [`Error::Io`] when writing these or earlier ones failed.
    /// - [`Error::NotWritable`] when an earlier call failed, or was dropped before it was
    ///   done.
    pub async fn write(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let mut rest = bytes;
        while !rest.is_empty() {
            let room = BLOCK - (self.len % BLOCK as u64) as usize;
            let (now, later) = rest.split_at(rest.len().min(room));
            self.crc = crc32c::crc32c_append(self.crc, now);
            self.len += now.len() as u64;
            if now.len() == room {
                self.end_block();
            }
            rest = later;
        }
        self.pieces.append(&[bytes]).await
    }

    fn end_block(&mut self) {
        self.crcs.extend_from_slice(&self.crc.to_le_bytes());
        self.crc = 0;
    }

    /// Ends the volume. It is there, closed and on disk, when this returns the length of
    /// its file.
    ///
    /// # Errors
    ///
    /// Same as [`write`](Self::write).
    pub async fn close(mut self) -> Result<u64, Error> {
        if !self.len.is_multiple_of(BLOCK as u64) {
            self.end_block();
        }
        self.pieces.fill_up(PAGE).await?;
        self.pieces.append(&[&self.crcs]).await?;
        let (shelf, id, end) = (self.shelf, self.id, self.pieces.len());
        let footer = VolumeFooter { shelf, id, closed_ms: now_ms(), chunks: 0, end, parity: Some(self.len) };
        self.pieces.finish(&footer.encode()).await
    }
}
