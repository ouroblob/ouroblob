use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::format::check;
use crate::format::seal;
use crate::format::u16_at;
use crate::format::u64_at;
use crate::format::uuid_at;

pub(crate) const LEN: usize = 64;

const MAGIC: &[u8; 8] = b"OUROSHLF";
const VERSION: u16 = 1;

/// The content of `shelf.meta`, written once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ShelfMeta {
    pub(crate) id: ShelfId,
    pub(crate) uuid: Uuid,
    pub(crate) disk: Disk,
}

impl ShelfMeta {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let disk: u16 = match self.disk {
            Disk::Ssd => 1,
            Disk::Hdd => 2,
        };
        let mut buf = vec![0; LEN];
        buf[0..8].copy_from_slice(MAGIC);
        buf[8..10].copy_from_slice(&VERSION.to_le_bytes());
        buf[10..12].copy_from_slice(&disk.to_le_bytes());
        buf[16..24].copy_from_slice(&self.id.get().to_le_bytes());
        buf[24..40].copy_from_slice(self.uuid.as_bytes());
        seal(&mut buf);
        buf
    }

    pub(crate) fn decode(buf: &[u8]) -> Result<Self, &'static str> {
        if buf.len() != LEN {
            return Err("wrong length");
        }
        check(buf, MAGIC, VERSION)?;
        let disk = match u16_at(buf, 10) {
            1 => Disk::Ssd,
            2 => Disk::Hdd,
            _ => return Err("unknown disk type"),
        };
        Ok(Self { id: ShelfId::new(u64_at(buf, 16)), uuid: uuid_at(buf, 24), disk })
    }
}

#[cfg(test)]
#[path = "tests/shelf_meta.rs"]
mod tests;
