use bytes::Bytes;
use bytes::BytesMut;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk;
use crate::chunk::ChunkHeader;
use crate::chunk::HEADER;
use crate::error::Error;
use crate::format::PAGE;
use crate::volume_chunks::Chunk;
use crate::volume_footer::VolumeFooter;
use crate::volume_header::VolumeHeader;

/// Finds the chunks in the bytes of a closed volume that isn't there as a file, such as
/// one that is restored from others.
///
/// It takes the bytes in pieces of any size, and keeps only what it needs for the next
/// chunk. Everything is checked. After an error, nothing more can be found.
#[derive(Debug)]
pub struct VolumeParser {
    shelf: ShelfId,
    id: VolumeId,
    /// Where the footer starts.
    end: u64,
    /// The file system, once the header is there.
    uuid: Option<Uuid>,
    /// Where the next thing starts.
    position: u64,
    /// The bytes from there on.
    bytes: BytesMut,
    chunks: u64,
    is_done: bool,
}

impl VolumeParser {
    /// The file of the volume has `len` bytes.
    pub fn new(shelf: ShelfId, id: VolumeId, len: u64) -> Self {
        let end = len.saturating_sub(PAGE as u64);
        let (position, bytes) = (0, BytesMut::new());
        Self { shelf, id, end, uuid: None, position, bytes, chunks: 0, is_done: false }
    }

    /// Adds the next bytes of the file.
    pub fn push(&mut self, bytes: &[u8]) {
        self.bytes.extend_from_slice(bytes);
    }

    /// Whether the whole volume was there, and nothing in it is missing.
    pub fn is_done(&self) -> bool {
        self.is_done
    }

    /// Returns the next chunk with its data, or nothing if more bytes are needed or this
    /// [is done](Self::is_done).
    ///
    /// # Errors
    ///
    /// [`Error::Damaged`] when this isn't the volume, or not as it was written.
    pub fn next_chunk(&mut self) -> Result<Option<Chunk>, Error> {
        loop {
            let Some(uuid) = self.uuid else {
                let Some(page) = self.bytes.get(..PAGE) else { return Ok(None) };
                let header = VolumeHeader::decode(page).map_err(|reason| self.damaged(reason))?;
                if header.id != self.id {
                    return Err(self.damaged("it is another volume"));
                }
                self.uuid = Some(header.shelf);
                self.skip(PAGE);
                continue;
            };
            if self.is_done {
                return Ok(None);
            }
            if self.position > self.end {
                return Err(self.damaged("the volume is too short"));
            }
            if self.position == self.end {
                self.finish(uuid)?;
                return Ok(None);
            }
            let page_end = self.position.next_multiple_of(PAGE as u64).min(self.end);
            let to_page_end = (page_end - self.position) as usize;
            // Between two batches there are zeros, and there may be less than a header
            let needed = if to_page_end == 0 { HEADER } else { to_page_end.min(HEADER) };
            let Some(start) = self.bytes.get(..needed) else { return Ok(None) };
            if ChunkHeader::is_at_start_of(start) {
                return self.chunk(uuid);
            }
            let Some(rest) = self.bytes.get(..to_page_end) else { return Ok(None) };
            if rest.is_empty() || rest.iter().any(|byte| *byte != 0) {
                return Err(self.damaged("no chunk starts there"));
            }
            self.skip(to_page_end);
        }
    }

    /// Returns the chunk at the position, once all of it is there.
    fn chunk(&mut self, uuid: Uuid) -> Result<Option<Chunk>, Error> {
        if self.bytes.len() < HEADER {
            return Ok(None);
        }
        let header = ChunkHeader::decode(&self.bytes).map_err(|reason| self.damaged(reason))?;
        if (header.shelf, header.volume, header.position) != (uuid, self.id, self.position) {
            return Err(self.damaged("it was written to another place"));
        }
        let (len, owner_len) = (header.data_len as usize, usize::from(header.owner_len));
        let size = chunk::chunk_size(len, owner_len);
        if self.position + size as u64 > self.end {
            return Err(self.damaged("the chunk is cut off"));
        }
        if self.bytes.len() < size {
            return Ok(None);
        }
        let (offset, start) = (self.offset(), chunk::data_start(len));
        let bytes = self.bytes.split_to(size).freeze();
        // By its full name, as compio adds a method that hides it
        let data = Bytes::slice(&bytes, start..start + len);
        let owner = Bytes::copy_from_slice(&bytes[start + len..start + len + owner_len]);
        let crc = chunk::check_blocks(&data, &bytes[HEADER..start]).map_err(|reason| self.damaged(reason))?;
        if (crc, crc32c::crc32c(&owner)) != (header.data_crc, header.owner_crc) {
            return Err(self.damaged("the data or the owner has a wrong CRC"));
        }
        self.position += size as u64;
        self.chunks += 1;
        let written_ms = header.written_ms;
        Ok(Some(Chunk { offset, owner, written_ms, len: len as u64, crc, data: Some(data) }))
    }

    /// Checks the footer against what came before it, once it is there.
    fn finish(&mut self, uuid: Uuid) -> Result<(), Error> {
        let Some(page) = self.bytes.get(..PAGE) else { return Ok(()) };
        let footer = VolumeFooter::decode(page).map_err(|reason| self.damaged(reason))?;
        if (footer.shelf, footer.id, footer.chunks) != (uuid, self.id, self.chunks) {
            return Err(self.damaged("a chunk is missing before the footer"));
        }
        self.is_done = true;
        Ok(())
    }

    fn skip(&mut self, len: usize) {
        drop(self.bytes.split_to(len));
        self.position += len as u64;
    }

    fn offset(&self) -> Offset {
        Offset { shelf: self.shelf, volume: self.id, position: self.position }
    }

    fn damaged(&self, reason: &'static str) -> Error {
        Error::Damaged { offset: self.offset(), reason }
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/volume_parser.rs"]
mod tests;
