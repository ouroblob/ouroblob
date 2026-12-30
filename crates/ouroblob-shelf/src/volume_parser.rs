use bytes::BytesMut;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk::Chunk;
use crate::chunk::ChunkHeader;
use crate::chunk::HEADER;
use crate::chunk::chunk_size;
use crate::error::Error;
use crate::format::PAGE;
use crate::format::VolumeFooter;
use crate::format::VolumeHeader;

/// Finds the chunks in the bytes of a closed volume that isn't there as a file, such as
/// one that is restored from others.
///
/// It takes the bytes in pieces of any size, and keeps only what it needs for the next
/// chunk. Everything is checked. After an error, it can only go on somewhere else, with
/// [`resume_at`](Self::resume_at).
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
    after: Option<u64>,
    /// Whether something was left out, so that nobody knows how many chunks there were.
    has_gap: bool,
    is_done: bool,
}

impl VolumeParser {
    /// The file of the volume has `len` bytes.
    pub fn new(shelf: ShelfId, id: VolumeId, len: u64) -> Self {
        let end = len.saturating_sub(PAGE as u64);
        let (position, bytes) = (0, BytesMut::new());
        Self {
            shelf,
            id,
            end,
            uuid: None,
            position,
            bytes,
            chunks: 0,
            after: None,
            has_gap: false,
            is_done: false,
        }
    }

    /// Returns where the next chunk starts, or what was found instead of it.
    pub fn position(&self) -> u64 {
        self.position
    }

    /// Returns where the next chunk starts after the one at the position, if the header of
    /// that is fine. The rest of it may be damaged.
    pub fn after(&self) -> Option<u64> {
        self.after
    }

    /// Returns where the footer starts, after the last chunk.
    pub fn end(&self) -> u64 {
        self.end
    }

    /// Forgets the bytes that were not used yet. The next ones are those from `position`
    /// on, where a chunk starts, or the footer.
    pub fn resume_at(&mut self, position: u64) {
        self.has_gap |= position != self.position;
        self.position = position;
        self.after = None;
        self.is_done = false;
        self.bytes.clear();
    }

    /// Tells whether `page`, which is at `position` in the file, starts a batch. Each batch
    /// can be read without what is before it.
    pub fn is_batch(&self, position: u64, page: &[u8]) -> bool {
        ChunkHeader::is_at_start_of(page)
            && ChunkHeader::decode(page).is_ok_and(|header| {
                let is_ours = (header.volume, header.position) == (self.id, position);
                is_ours && header.first_of_batch && self.uuid.is_none_or(|uuid| uuid == header.shelf)
            })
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
    /// [`Error::Damaged`] when this isn't the volume, or not as it was written, and
    /// [`Error::Newer`] when a newer version has written it.
    pub fn next_chunk(&mut self) -> Result<Option<Chunk>, Error> {
        loop {
            if self.position == 0 {
                let Some(page) = self.bytes.get(..PAGE) else { return Ok(None) };
                let header = VolumeHeader::decode(page).map_err(|reason| self.damaged(reason))?;
                if header.id != self.id {
                    return Err(self.damaged("it is another volume"));
                }
                self.uuid = Some(header.shelf);
                self.skip(PAGE);
                continue;
            }
            if self.is_done {
                return Ok(None);
            }
            if self.position > self.end {
                return Err(self.damaged("the volume is too short"));
            }
            if self.position == self.end {
                // The footer must fit what came before it
                let Some(page) = self.bytes.get(..PAGE) else { return Ok(None) };
                let footer = VolumeFooter::decode(page).map_err(|reason| self.damaged(reason))?;
                let is_ours = footer.id == self.id && self.uuid.is_none_or(|uuid| uuid == footer.shelf);
                if !is_ours || !self.has_gap && footer.chunks != self.chunks {
                    return Err(self.damaged("a chunk is missing before the footer"));
                }
                self.is_done = true;
                return Ok(None);
            }
            let page_end = self.position.next_multiple_of(PAGE as u64).min(self.end);
            let to_page_end = (page_end - self.position) as usize;
            // Between two batches there are zeros, and there may be less than a header
            let needed = if to_page_end == 0 { HEADER } else { to_page_end.min(HEADER) };
            let Some(start) = self.bytes.get(..needed) else { return Ok(None) };
            if ChunkHeader::is_at_start_of(start) {
                if self.bytes.len() < HEADER {
                    return Ok(None);
                }
                let header = ChunkHeader::decode(&self.bytes).map_err(|reason| self.damaged(reason))?;
                let is_ours = self.uuid.is_none_or(|uuid| uuid == header.shelf);
                if !is_ours || (header.volume, header.position) != (self.id, self.position) {
                    return Err(self.damaged("it was written to another place"));
                }
                let size = chunk_size(header.data_len as usize, usize::from(header.owner_len));
                if self.position + size as u64 > self.end {
                    return Err(self.damaged("the chunk is cut off"));
                }
                self.after = Some(self.position + size as u64);
                if self.bytes.len() < size {
                    return Ok(None);
                }
                let chunk = Chunk::parse(self.offset(), &self.bytes.split_to(size).freeze())?;
                self.position += size as u64;
                self.after = None;
                self.chunks += 1;
                return Ok(Some(chunk));
            }
            let Some(rest) = self.bytes.get(..to_page_end) else { return Ok(None) };
            if rest.is_empty() || rest.iter().any(|byte| *byte != 0) {
                return Err(self.damaged("no chunk starts there"));
            }
            self.skip(to_page_end);
        }
    }

    fn skip(&mut self, len: usize) {
        drop(self.bytes.split_to(len));
        self.position += len as u64;
    }

    fn offset(&self) -> Offset {
        Offset { shelf: self.shelf, volume: self.id, position: self.position }
    }

    fn damaged(&self, reason: &'static str) -> Error {
        Error::unreadable(self.offset(), reason)
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/volume_parser.rs"]
mod tests;
