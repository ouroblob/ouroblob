use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use ouroblob_types::crc32c;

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
const AFTER_BLOCK: u32 = after_block();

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

    /// Decodes the header at the start of `buf`, which has the magic.
    pub(crate) fn decode(buf: &[u8]) -> Result<Self, &'static str> {
        let Some(buf) = buf.get(..HEADER) else {
            return Err("the header is cut off");
        };
        if u32_at(buf, HEADER - CRC) != crc32c::crc32c(&buf[..HEADER - CRC]) {
            return Err("the header has a wrong CRC");
        }
        if u16_at(buf, 4) & !FIRST_OF_BATCH != 0 {
            return Err("it was written by a newer version");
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

/// Returns x to the power of the bits of a block.
const fn after_block() -> u32 {
    // x, which is squared until the power is right
    let mut power = 1 << 30;
    let mut bits = 1;
    while bits < BLOCK * 8 {
        power = multiply(power, power);
        bits *= 2;
    }
    power
}

#[cfg(test)]
#[path = "tests/chunk.rs"]
mod tests;
