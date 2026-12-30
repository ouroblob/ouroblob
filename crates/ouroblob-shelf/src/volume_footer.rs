use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::format::PAGE;
use crate::format::check;
use crate::format::seal;
use crate::format::u16_at;
use crate::format::u64_at;
use crate::format::uuid_at;
use crate::volume_kind::VolumeKind;

const MAGIC: &[u8; 8] = b"OUROEND\0";
const VERSION: u16 = 1;
/// A flag.
const HAS_PARITY: u16 = 1;

/// The last page of a closed volume: nothing before it is missing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct VolumeFooter {
    pub(crate) shelf: Uuid,
    pub(crate) id: VolumeId,
    pub(crate) closed_ms: u64,
    pub(crate) chunks: u64,
    /// Where the last chunk ends, with the zeros up to a multiple of 8. It is
    /// the end of the volume header if there is no chunk.
    pub(crate) end: u64,
    /// How many bytes of parity it has, if that is what it has.
    pub(crate) parity: Option<u64>,
}

impl VolumeFooter {
    pub(crate) fn kind(&self) -> VolumeKind {
        if self.parity.is_some() { VolumeKind::Parity } else { VolumeKind::Data }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buf = vec![0; PAGE];
        buf[0..8].copy_from_slice(MAGIC);
        buf[8..10].copy_from_slice(&VERSION.to_le_bytes());
        buf[16..32].copy_from_slice(self.shelf.as_bytes());
        buf[32..40].copy_from_slice(&self.id.get().to_le_bytes());
        buf[40..48].copy_from_slice(&self.closed_ms.to_le_bytes());
        buf[48..56].copy_from_slice(&self.chunks.to_le_bytes());
        buf[56..64].copy_from_slice(&self.end.to_le_bytes());
        if let Some(len) = self.parity {
            buf[10..12].copy_from_slice(&HAS_PARITY.to_le_bytes());
            buf[64..72].copy_from_slice(&len.to_le_bytes());
        }
        seal(&mut buf);
        buf
    }

    pub(crate) fn decode(buf: &[u8]) -> Result<Self, &'static str> {
        if buf.len() != PAGE {
            return Err("wrong length");
        }
        check(buf, MAGIC, VERSION)?;
        Ok(Self {
            shelf: uuid_at(buf, 16),
            id: VolumeId::new(u64_at(buf, 32)),
            closed_ms: u64_at(buf, 40),
            chunks: u64_at(buf, 48),
            end: u64_at(buf, 56),
            parity: (u16_at(buf, 10) & HAS_PARITY != 0).then(|| u64_at(buf, 64)),
        })
    }
}

#[cfg(test)]
#[path = "tests/volume_footer.rs"]
mod tests;
