use std::ops::Range;

use bytes::Bytes;
use ouroblob_types::Offset;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use ouroblob_types::crc32c;

use crate::error::Error;
use crate::format::NEWER;
use crate::format::seal;
use crate::format::u16_at;
use crate::format::u32_at;
use crate::format::u64_at;
use crate::format::uuid_at;

/// The bytes of a chunk header.
pub(crate) const HEADER: usize = 64;
/// The bytes of data that share a CRC.
pub(crate) const BLOCK: usize = 64 * 1024;
/// The bytes of a CRC.
pub(crate) const CRC: usize = 4;
/// Chunks start at multiples of this.
pub(crate) const ALIGN: usize = 8;

pub(crate) const MAX_DATA: usize = 8 * 1024 * 1024;
pub(crate) const MAX_OWNER: usize = 4096;

/// The most that comes before the data: the header and the CRCs.
pub(crate) const MAX_HEAD: usize = HEADER + MAX_DATA / BLOCK * CRC;

/// The polynomial of CRC32C, with the lowest power in the highest bit.
const POLYNOMIAL: u32 = 0x82f6_3b78;
/// What the CRC of something is multiplied with when a full block comes after it.
const AFTER_BLOCK: u32 = {
    // x, which is squared until the power is that of the bits of a block
    let mut power = 1 << 30;
    let mut bits = 1;
    while bits < BLOCK * 8 {
        power = multiply(power, power);
        bits *= 2;
    }
    power
};

const MAGIC: &[u8; 4] = b"CHNK";
const FIRST_OF_BATCH: u16 = 1;

/// What comes before the data of a chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ChunkHeader {
    pub(crate) first_of_batch: bool,
    pub(crate) owner_len: u16,
    pub(crate) shelf: Uuid,
    pub(crate) volume: VolumeId,
    pub(crate) position: u64,
    pub(crate) written_ms: u64,
    pub(crate) data_len: u32,
    pub(crate) data_crc: u32,
    pub(crate) owner_crc: u32,
}

impl ChunkHeader {
    pub(crate) fn encode(&self) -> [u8; HEADER] {
        let flags = if self.first_of_batch { FIRST_OF_BATCH } else { 0 };
        let mut buf = [0; HEADER];
        buf[0..4].copy_from_slice(MAGIC);
        buf[4..6].copy_from_slice(&flags.to_le_bytes());
        buf[6..8].copy_from_slice(&self.owner_len.to_le_bytes());
        buf[8..24].copy_from_slice(self.shelf.as_bytes());
        buf[24..32].copy_from_slice(&self.volume.get().to_le_bytes());
        buf[32..40].copy_from_slice(&self.position.to_le_bytes());
        buf[40..48].copy_from_slice(&self.written_ms.to_le_bytes());
        buf[48..52].copy_from_slice(&self.data_len.to_le_bytes());
        buf[52..56].copy_from_slice(&self.data_crc.to_le_bytes());
        buf[56..60].copy_from_slice(&self.owner_crc.to_le_bytes());
        seal(&mut buf);
        buf
    }

    /// Whether `buf` has the magic of a chunk.
    pub(crate) fn is_at_start_of(buf: &[u8]) -> bool {
        buf.starts_with(MAGIC)
    }

    /// Decodes the header at the start of `buf`, and checks that it was written at this offset,
    /// on the shelf with this UUID.
    pub(crate) fn find(buf: &[u8], offset: Offset, shelf: Uuid) -> Result<Self, Error> {
        if !Self::is_at_start_of(buf) {
            return Err(Error::NoChunk { offset });
        }
        let damaged = |reason| Error::unreadable(offset, reason);
        let header = Self::decode(buf).map_err(damaged)?;
        if (header.shelf, header.volume, header.position) != (shelf, offset.volume, offset.position) {
            return Err(damaged("it was written to another place"));
        }
        Ok(header)
    }

    /// Decodes the header at the start of `buf`, which has the magic.
    pub(crate) fn decode(buf: &[u8]) -> Result<Self, &'static str> {
        let Some(buf) = buf.get(..HEADER) else {
            return Err("the header is cut off");
        };
        if u32_at(buf, HEADER - CRC) != crc32c::crc32c(&buf[..HEADER - CRC]) {
            return Err("the header has a wrong CRC");
        }
        if u16_at(buf, 4) & !FIRST_OF_BATCH != 0 {
            return Err(NEWER);
        }
        let header = Self {
            first_of_batch: u16_at(buf, 4) & FIRST_OF_BATCH != 0,
            owner_len: u16_at(buf, 6),
            shelf: uuid_at(buf, 8),
            volume: VolumeId::new(u64_at(buf, 24)),
            position: u64_at(buf, 32),
            written_ms: u64_at(buf, 40),
            data_len: u32_at(buf, 48),
            data_crc: u32_at(buf, 52),
            owner_crc: u32_at(buf, 56),
        };
        if header.data_len as usize > MAX_DATA || usize::from(header.owner_len) > MAX_OWNER {
            return Err("the lengths are too large");
        }
        Ok(header)
    }
}

/// Where the data starts in a chunk with `len` bytes of it: after the header
/// and the CRCs.
pub(crate) fn data_start(len: usize) -> usize {
    HEADER + len.div_ceil(BLOCK) * CRC
}

/// The bytes a chunk takes, up to where the next one may start.
pub(crate) fn chunk_size(data_len: usize, owner_len: usize) -> usize {
    (data_start(data_len) + data_len + owner_len).next_multiple_of(ALIGN)
}

/// Checks each block of `data` against its CRC in `crcs`, and returns the CRC of
/// all.
pub(crate) fn check_blocks(data: &[u8], crcs: &[u8]) -> Result<u32, &'static str> {
    let mut all = 0;
    for (index, block) in data.chunks(BLOCK).enumerate() {
        let crc = crc32c(block);
        if crcs.get(index * CRC..(index + 1) * CRC) != Some(&crc.to_le_bytes()) {
            return Err("the data has a wrong CRC");
        }
        all = append_crc(all, crc, block.len());
    }
    Ok(all)
}

/// Returns the CRC of some data and the block after it, from those of both. Unlike
/// `crc32c_combine`, it takes less time than reading a full block.
pub(crate) fn append_crc(all: u32, block_crc: u32, block_len: usize) -> u32 {
    match block_len {
        BLOCK => multiply(all, AFTER_BLOCK) ^ block_crc,
        // The same whatever comes after, so also if there is nothing before
        _ if all == 0 => block_crc,
        _ => crc32c::crc32c_combine(all, block_crc, block_len),
    }
}

/// Multiplies two polynomials over the bits 0 and 1, modulo that of CRC32C.
const fn multiply(a: u32, mut b: u32) -> u32 {
    let mut product = 0;
    let mut bit = 1 << 31;
    while bit != 0 {
        if a & bit != 0 {
            product ^= b;
        }
        b = if b & 1 == 0 { b >> 1 } else { b >> 1 ^ POLYNOMIAL };
        bit >>= 1;
    }
    product
}

/// A chunk that was checked, and can be written.
#[derive(Debug)]
pub(crate) struct NewChunk {
    pub(crate) owner: Bytes,
    pub(crate) data: Bytes,
    data_crc: u32,
    block_crcs: Vec<u32>,
}

impl NewChunk {
    /// `crc` is what the CRC32C of the data must be.
    pub(crate) fn new(owner: Bytes, data: Bytes, crc: u32) -> Result<Self, Error> {
        if owner.len() > MAX_OWNER {
            return Err(Error::InvalidArgument { reason: "the owner is longer than 4096 bytes" });
        }
        if data.len() > MAX_DATA {
            return Err(Error::InvalidArgument { reason: "the data is longer than 8 MiB" });
        }
        let block_crcs: Vec<u32> = data.chunks(BLOCK).map(crc32c).collect();
        // Made of the CRCs of the blocks, so that those are right as well
        let data_crc = data
            .chunks(BLOCK)
            .zip(&block_crcs)
            .fold(0, |all, (block, crc)| append_crc(all, *crc, block.len()));
        if data_crc != crc {
            return Err(Error::InvalidArgument { reason: "the data doesn't match its CRC" });
        }
        Ok(Self { owner, data, data_crc, block_crcs })
    }

    /// The bytes it takes, up to where the next one may start.
    pub(crate) fn size(&self) -> usize {
        chunk_size(self.data.len(), self.owner.len())
    }

    /// Returns what comes before the data. The owner is after it, and then zeros up to
    /// the size.
    pub(crate) fn head(&self, place: ChunkPlace) -> Vec<u8> {
        let header = ChunkHeader {
            first_of_batch: place.first_of_batch,
            owner_len: u16::try_from(self.owner.len()).expect("it was checked"),
            shelf: place.shelf,
            volume: place.volume,
            position: place.position,
            written_ms: place.written_ms,
            data_len: u32::try_from(self.data.len()).expect("it was checked"),
            data_crc: self.data_crc,
            owner_crc: crc32c::crc32c(&self.owner),
        };
        let mut head = Vec::with_capacity(HEADER + self.block_crcs.len() * CRC);
        head.extend_from_slice(&header.encode());
        self.block_crcs.iter().for_each(|crc| head.extend_from_slice(&crc.to_le_bytes()));
        head
    }
}

/// Where and when a chunk is written.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ChunkPlace {
    pub(crate) first_of_batch: bool,
    pub(crate) shelf: Uuid,
    pub(crate) volume: VolumeId,
    pub(crate) position: u64,
    pub(crate) written_ms: u64,
}

/// A chunk that was found by going through a volume.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Chunk {
    /// Where it is.
    pub offset: Offset,
    /// Who it was written for.
    pub owner: Bytes,
    /// When it was written, in milliseconds since 1970, by the clock of the node.
    pub written_ms: u64,
    /// The length of its data.
    pub len: u64,
    /// The CRC32C of its data.
    pub crc: u32,
    /// Its data, from [`Volume::chunks_with_data`](crate::Volume::chunks_with_data).
    pub data: Option<Bytes>,
}

impl Chunk {
    /// Returns the most bytes that a chunk with so much data takes in the file.
    pub fn max_size(data_len: u64) -> u64 {
        let data_len = usize::try_from(data_len).unwrap_or(usize::MAX).min(MAX_DATA);
        chunk_size(data_len, MAX_OWNER) as u64
    }

    /// Reads and checks the chunk that was written at `offset`, from the bytes that start
    /// there. There may be more of them.
    ///
    /// # Errors
    ///
    /// [`Error::Damaged`] when no chunk is there, or not as it was written, and
    /// [`Error::Newer`] when a newer version has written it.
    pub fn parse(offset: Offset, bytes: &Bytes) -> Result<Self, Error> {
        let damaged = |reason| Error::unreadable(offset, reason);
        if !ChunkHeader::is_at_start_of(bytes) {
            return Err(damaged("no chunk starts there"));
        }
        let header = ChunkHeader::decode(bytes).map_err(damaged)?;
        if (header.volume, header.position) != (offset.volume, offset.position) {
            return Err(damaged("it was written to another place"));
        }
        let (len, owner_len) = (header.data_len as usize, usize::from(header.owner_len));
        let start = data_start(len);
        let end = start + len;
        if bytes.len() < end + owner_len {
            return Err(damaged("the chunk is cut off"));
        }
        // By its full name, as compio adds a method that hides it
        let data = Bytes::slice(bytes, start..end);
        let owner = Bytes::copy_from_slice(&bytes[end..end + owner_len]);
        let crc = check_blocks(&data, &bytes[HEADER..start]).map_err(damaged)?;
        if (crc, crc32c::crc32c(&owner)) != (header.data_crc, header.owner_crc) {
            return Err(damaged("the data or the owner has a wrong CRC"));
        }
        let written_ms = header.written_ms;
        Ok(Self { offset, owner, written_ms, len: len as u64, crc, data: Some(data) })
    }
}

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
        Some(chunk_size(header.data_len as usize, usize::from(header.owner_len)) as u64)
    }

    /// Returns where in the file the next piece is that is missing, or nothing if all are
    /// there.
    pub fn missing(&self) -> Option<Range<u64>> {
        let range = match self.header {
            None => 0..HEADER,
            Some(header) => {
                let (start, end) = data_range(&header);
                match self.blocks.iter().position(Option::is_none) {
                    _ if self.crcs.is_none() => HEADER..start,
                    Some(index) => block_range(start, end, index),
                    None if self.owner.is_none() => end..end + usize::from(header.owner_len),
                    None => return None,
                }
            }
        };
        Some(self.offset.position + range.start as u64..self.offset.position + range.end as u64)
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
            // They are right if they make that of the data together
            self.crcs = find(HEADER..start).and_then(|bytes| {
                let crcs: Vec<_> = (0..bytes.len() / CRC).map(|index| u32_at(&bytes, index * CRC)).collect();
                let (mut left, mut all) = (header.data_len as usize, 0);
                for crc in &crcs {
                    let len = left.min(BLOCK);
                    all = crc32c::crc32c_combine(all, *crc, len);
                    left -= len;
                }
                (left == 0 && all == header.data_crc).then_some(crcs)
            });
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
    let start = data_start(header.data_len as usize);
    (start, start + header.data_len as usize)
}

fn block_range(data_start: usize, data_end: usize, index: usize) -> Range<usize> {
    let start = data_start + index * BLOCK;
    start..data_end.min(start + BLOCK)
}

/// Reads part of a chunk that isn't in a file: it says which bytes that takes, and checks
/// them. As a record tells how long the chunk is, these are known before anything is read.
#[derive(Clone, Debug)]
pub struct ChunkRange {
    /// The length of all data, and the part that is wanted.
    len: usize,
    range: Range<usize>,
    /// The blocks that have it.
    blocks: Range<usize>,
}

impl ChunkRange {
    /// Reads `range` of a chunk with `len` bytes of data, or returns nothing if no chunk has
    /// that.
    pub fn new(len: u64, range: Range<u64>) -> Option<Self> {
        let len = usize::try_from(len).ok().filter(|len| *len <= MAX_DATA)?;
        let range = usize::try_from(range.start).ok()?..usize::try_from(range.end).ok()?;
        if range.start > range.end || range.end > len {
            return None;
        }
        // Nothing has no blocks, wherever it is
        let range = if range.is_empty() { 0..0 } else { range };
        let blocks = range.start / BLOCK * BLOCK..range.end.next_multiple_of(BLOCK).min(len);
        Some(Self { len, range, blocks })
    }

    /// Returns where the header and the CRCs are, counted from the start of the chunk.
    pub fn head(&self) -> Range<u64> {
        0..data_start(self.len) as u64
    }

    /// Returns where the data is that has the range, counted from the start of the chunk.
    pub fn data(&self) -> Range<u64> {
        let start = data_start(self.len);
        (start + self.blocks.start) as u64..(start + self.blocks.end) as u64
    }

    /// Returns the range that was wanted, from the bytes at [`head`](Self::head) and
    /// [`data`](Self::data) of the chunk at `offset`, whose data has this CRC32C. If the UUID of
    /// its shelf is known, that must be right as well.
    ///
    /// # Errors
    ///
    /// - [`Error::Damaged`] when these are not the bytes that were written.
    /// - [`Error::Newer`] when a newer version has written them.
    /// - [`Error::OtherChunk`] when they are of another chunk.
    pub fn check(
        &self,
        (offset, shelf): (Offset, Option<Uuid>),
        crc: u32,
        head: &[u8],
        data: &Bytes,
    ) -> Result<Bytes, Error> {
        let damaged = |reason| Error::unreadable(offset, reason);
        if !ChunkHeader::is_at_start_of(head) {
            return Err(damaged("no chunk starts there"));
        }
        let header = ChunkHeader::decode(head).map_err(damaged)?;
        let is_other_shelf = shelf.is_some_and(|shelf| shelf != header.shelf);
        if is_other_shelf || (header.volume, header.position) != (offset.volume, offset.position) {
            return Err(damaged("it was written to another place"));
        }
        if (header.data_len as usize, header.data_crc) != (self.len, crc) {
            return Err(Error::OtherChunk { offset });
        }
        let crcs = head.get(HEADER..data_start(self.len));
        let crcs = crcs.ok_or_else(|| damaged("the CRCs are cut off"))?;
        // Otherwise, a block and its CRC could both be of something else
        let mut all = 0;
        for (index, block_crc) in crcs.chunks(CRC).enumerate() {
            all = append_crc(all, u32_at(block_crc, 0), BLOCK.min(self.len - index * BLOCK));
        }
        if all != crc {
            return Err(damaged("the CRCs are not those of the data"));
        }
        if data.len() != self.blocks.len() {
            return Err(damaged("the data is cut off"));
        }
        check_blocks(data, &crcs[self.blocks.start / BLOCK * CRC..]).map_err(damaged)?;
        // By its full name, as compio adds a method that hides it
        let start = self.range.start - self.blocks.start;
        Ok(Bytes::slice(data, start..start + self.range.len()))
    }
}

#[cfg(test)]
#[path = "tests/chunk.rs"]
mod tests;
