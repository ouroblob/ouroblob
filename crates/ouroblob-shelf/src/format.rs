//! What the formats of all files have in common.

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

pub(crate) fn uuid_at(buf: &[u8], at: usize) -> ouroblob_types::Uuid {
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&buf[at..at + 16]);
    ouroblob_types::Uuid::from_bytes(bytes)
}
