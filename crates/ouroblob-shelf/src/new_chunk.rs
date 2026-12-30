use bytes::Bytes;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use ouroblob_types::crc32c;

use crate::chunk::BLOCK;
use crate::chunk::CRC;
use crate::chunk::ChunkHeader;
use crate::chunk::HEADER;
use crate::chunk::MAX_DATA;
use crate::chunk::MAX_OWNER;
use crate::chunk::append_crc;
use crate::chunk::chunk_size;
use crate::error::Error;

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
