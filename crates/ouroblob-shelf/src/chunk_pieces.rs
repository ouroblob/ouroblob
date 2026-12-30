use std::ops::Range;

use bytes::Bytes;
use ouroblob_types::Offset;

use crate::chunk;
use crate::chunk::BLOCK;
use crate::chunk::CRC;
use crate::chunk::ChunkHeader;
use crate::chunk::HEADER;
use crate::format::u32_at;
use crate::volume_chunks::Chunk;

/// Puts a chunk together from bytes that may be wrong in places, such as those that were
/// restored in several ways. Each piece of it has a CRC of its own, so it takes only what
/// is right.
#[derive(Debug)]
pub struct ChunkPieces {
    offset: Offset,
    header: Option<ChunkHeader>,
    /// The CRC of each block of the data.
    crcs: Option<Vec<u32>>,
    blocks: Vec<Option<Bytes>>,
    owner: Option<Bytes>,
}

impl ChunkPieces {
    /// Has nothing yet of the chunk that was written at `offset`.
    pub fn new(offset: Offset) -> Self {
        Self { offset, header: None, crcs: None, blocks: Vec::new(), owner: None }
    }

    /// Returns how many bytes the chunk takes in the file, once its header is there.
    pub fn size(&self) -> Option<u64> {
        let header = self.header?;
        Some(chunk::chunk_size(header.data_len as usize, usize::from(header.owner_len)) as u64)
    }

    /// Returns where in the file the next piece is that is missing, or nothing if all are
    /// there.
    pub fn missing(&self) -> Option<Range<u64>> {
        let range = self.next_missing()?;
        Some(self.offset.position + range.start as u64..self.offset.position + range.end as u64)
    }

    fn next_missing(&self) -> Option<Range<usize>> {
        let Some(header) = self.header else { return Some(0..HEADER) };
        let (start, end) = data_range(&header);
        if self.crcs.is_none() {
            return Some(HEADER..start);
        }
        match self.blocks.iter().position(Option::is_none) {
            Some(index) => Some(block_range(start, end, index)),
            None if self.owner.is_none() => Some(end..end + usize::from(header.owner_len)),
            None => None,
        }
    }

    /// Takes all pieces that are missing and right of the bytes that are at `start` in the
    /// file.
    pub fn offer(&mut self, start: u64, bytes: &Bytes) {
        // Where a piece of the chunk is in the bytes, if they have all of it
        let shift = self.offset.position.checked_sub(start).and_then(|shift| usize::try_from(shift).ok());
        let from = start.checked_sub(self.offset.position).and_then(|from| usize::try_from(from).ok());
        let find = |range: Range<usize>| {
            let place = |at: usize| match (shift, from) {
                (Some(shift), _) => at.checked_add(shift),
                (None, Some(from)) => at.checked_sub(from),
                (None, None) => None,
            };
            let range = place(range.start)?..place(range.end)?;
            // By its full name, as compio adds a method that hides it
            (range.end <= bytes.len()).then(|| Bytes::slice(bytes, range))
        };
        if self.header.is_none() {
            let header = find(0..HEADER).filter(|bytes| ChunkHeader::is_at_start_of(bytes));
            let header = header.and_then(|bytes| ChunkHeader::decode(&bytes).ok());
            let place = (self.offset.volume, self.offset.position);
            self.header = header.filter(|header| (header.volume, header.position) == place);
        }
        let Some(header) = self.header else { return };
        let (start, end) = data_range(&header);
        if self.crcs.is_none() {
            self.crcs = find(HEADER..start).and_then(|bytes| read_crcs(&bytes, &header));
            self.blocks = vec![None; self.crcs.as_ref().map_or(0, Vec::len)];
        }
        let Some(crcs) = &self.crcs else { return };
        for (index, (block, crc)) in self.blocks.iter_mut().zip(crcs).enumerate() {
            if block.is_none() {
                let found = find(block_range(start, end, index));
                *block = found.filter(|bytes| crc32c::crc32c(bytes) == *crc);
            }
        }
        if self.owner.is_none() {
            let owner = find(end..end + usize::from(header.owner_len));
            self.owner = owner.filter(|bytes| crc32c::crc32c(bytes) == header.owner_crc);
        }
    }

    /// Returns the chunk, if nothing of it is missing.
    pub fn finish(self) -> Option<Chunk> {
        let header = self.header?;
        self.crcs?;
        let mut blocks = self.blocks.into_iter().collect::<Option<Vec<_>>>()?;
        let data = if blocks.len() == 1 { blocks.remove(0) } else { blocks.concat().into() };
        Some(Chunk {
            offset: self.offset,
            owner: Bytes::copy_from_slice(&self.owner?),
            written_ms: header.written_ms,
            len: u64::from(header.data_len),
            crc: header.data_crc,
            data: Some(data),
        })
    }
}

/// Returns where the data of a chunk is in it.
fn data_range(header: &ChunkHeader) -> (usize, usize) {
    let start = chunk::data_start(header.data_len as usize);
    (start, start + header.data_len as usize)
}

fn block_range(data_start: usize, data_end: usize, index: usize) -> Range<usize> {
    let start = data_start + index * BLOCK;
    start..data_end.min(start + BLOCK)
}

/// Reads the CRCs of the blocks, if all of them are right: together, they make that of the
/// data.
fn read_crcs(bytes: &[u8], header: &ChunkHeader) -> Option<Vec<u32>> {
    let crcs: Vec<_> = (0..bytes.len() / CRC).map(|index| u32_at(bytes, index * CRC)).collect();
    let mut left = header.data_len as usize;
    let mut all = 0;
    for crc in &crcs {
        let len = left.min(BLOCK);
        all = crc32c::crc32c_combine(all, *crc, len);
        left -= len;
    }
    (left == 0 && all == header.data_crc).then_some(crcs)
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/chunk_pieces.rs"]
mod tests;
