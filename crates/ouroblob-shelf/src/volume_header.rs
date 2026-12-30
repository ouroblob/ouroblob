use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::format::PAGE;
use crate::format::check;
use crate::format::seal;
use crate::format::u64_at;
use crate::format::uuid_at;

const MAGIC: &[u8; 8] = b"OUROVOL\0";
const VERSION: u16 = 1;
/// The version of a volume with parity, so that whoever knows only chunks refuses it.
const PARITY_VERSION: u16 = 2;

/// The first page of a volume file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct VolumeHeader {
    pub(crate) shelf: Uuid,
    pub(crate) id: VolumeId,
    pub(crate) created_ms: u64,
}

impl VolumeHeader {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buf = vec![0; PAGE];
        buf[0..8].copy_from_slice(MAGIC);
        buf[8..10].copy_from_slice(&VERSION.to_le_bytes());
        buf[16..32].copy_from_slice(self.shelf.as_bytes());
        buf[32..40].copy_from_slice(&self.id.get().to_le_bytes());
        buf[40..48].copy_from_slice(&self.created_ms.to_le_bytes());
        seal(&mut buf);
        buf
    }

    /// Encodes the first page of a volume with parity.
    pub(crate) fn encode_for_parity(&self) -> Vec<u8> {
        let mut buf = self.encode();
        buf[8..10].copy_from_slice(&PARITY_VERSION.to_le_bytes());
        seal(&mut buf);
        buf
    }

    /// Decodes the first page of a volume with chunks. A crash may have left a shorter one.
    pub(crate) fn decode(buf: &[u8]) -> Result<Self, &'static str> {
        if buf.len() != PAGE {
            return Err("wrong length");
        }
        if check(buf, MAGIC, PARITY_VERSION).is_ok() {
            return Err("it has parity, and no chunks");
        }
        check(buf, MAGIC, VERSION)?;
        Ok(Self { shelf: uuid_at(buf, 16), id: VolumeId::new(u64_at(buf, 32)), created_ms: u64_at(buf, 40) })
    }
}

#[cfg(test)]
#[path = "tests/volume_header.rs"]
mod tests;
