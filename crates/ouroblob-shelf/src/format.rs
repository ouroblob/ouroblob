//! The formats of the files, but for the chunks in them.

use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

/// The time to note in a file. It is only informative.
pub(crate) fn now_ms() -> u64 {
    ms_since_1970(SystemTime::now())
}

pub(crate) fn ms_since_1970(time: SystemTime) -> u64 {
    // A clock before 1970 is wrong anyway
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

/// The unit in which volumes are written.
pub(crate) const PAGE: usize = 4096;

/// Puts the CRC of everything before them in the last four bytes.
pub(crate) fn seal(buf: &mut [u8]) {
    let end = buf.len() - 4;
    let crc = crc32c::crc32c(&buf[..end]);
    buf[end..].copy_from_slice(&crc.to_le_bytes());
}

/// Why something can't be read that a newer version of the program has written. It isn't damaged,
/// and nobody may repair it.
pub(crate) const NEWER: &str = "it was written by a newer version";

/// Checks the magic at the start, the CRC of [`seal`], and the version after
/// the magic.
pub(crate) fn check(buf: &[u8], magic: &[u8; 8], version: u16) -> Result<(), &'static str> {
    let end = buf.len() - 4;
    if &buf[0..8] != magic {
        return Err("wrong magic");
    }
    if u32_at(buf, end) != crc32c::crc32c(&buf[..end]) {
        return Err("wrong CRC");
    }
    match u16_at(buf, 8) {
        found if found > version => Err(NEWER),
        found if found < version => Err("unknown version"),
        _ => Ok(()),
    }
}

pub(crate) fn u16_at(buf: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([buf[at], buf[at + 1]])
}

pub(crate) fn u32_at(buf: &[u8], at: usize) -> u32 {
    u32::from(u16_at(buf, at)) | u32::from(u16_at(buf, at + 2)) << 16
}

pub(crate) fn u64_at(buf: &[u8], at: usize) -> u64 {
    u64::from(u32_at(buf, at)) | u64::from(u32_at(buf, at + 4)) << 32
}

pub(crate) fn uuid_at(buf: &[u8], at: usize) -> Uuid {
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&buf[at..at + 16]);
    Uuid::from_bytes(bytes)
}

/// What a volume has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum VolumeKind {
    /// Chunks.
    Data,
    /// What restores other volumes of its group.
    Parity,
}

const VOLUME_MAGIC: &[u8; 8] = b"OUROVOL\0";
const VOLUME_VERSION: u16 = 1;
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
        buf[0..8].copy_from_slice(VOLUME_MAGIC);
        buf[8..10].copy_from_slice(&VOLUME_VERSION.to_le_bytes());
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
        if check(buf, VOLUME_MAGIC, PARITY_VERSION).is_ok() {
            return Err("it has parity, and no chunks");
        }
        check(buf, VOLUME_MAGIC, VOLUME_VERSION)?;
        Ok(Self { shelf: uuid_at(buf, 16), id: VolumeId::new(u64_at(buf, 32)), created_ms: u64_at(buf, 40) })
    }
}

const FOOTER_MAGIC: &[u8; 8] = b"OUROEND\0";
/// Older versions take a footer with a higher one for none, and the volume for one that was never
/// closed. So whoever changes this also gives the header another version, which they refuse.
const FOOTER_VERSION: u16 = 1;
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
        buf[0..8].copy_from_slice(FOOTER_MAGIC);
        buf[8..10].copy_from_slice(&FOOTER_VERSION.to_le_bytes());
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
        check(buf, FOOTER_MAGIC, FOOTER_VERSION)?;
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

const META_LEN: usize = 64;
const META_MAGIC: &[u8; 8] = b"OUROSHLF";
const META_VERSION: u16 = 1;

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
        let mut buf = vec![0; META_LEN];
        buf[0..8].copy_from_slice(META_MAGIC);
        buf[8..10].copy_from_slice(&META_VERSION.to_le_bytes());
        buf[10..12].copy_from_slice(&disk.to_le_bytes());
        buf[16..24].copy_from_slice(&self.id.get().to_le_bytes());
        buf[24..40].copy_from_slice(self.uuid.as_bytes());
        seal(&mut buf);
        buf
    }

    pub(crate) fn decode(buf: &[u8]) -> Result<Self, &'static str> {
        if buf.len() != META_LEN {
            return Err("wrong length");
        }
        check(buf, META_MAGIC, META_VERSION)?;
        let disk = match u16_at(buf, 10) {
            1 => Disk::Ssd,
            2 => Disk::Hdd,
            _ => return Err("unknown disk type"),
        };
        Ok(Self { id: ShelfId::new(u64_at(buf, 16)), uuid: uuid_at(buf, 24), disk })
    }
}

#[cfg(test)]
#[path = "tests/format.rs"]
mod tests;
