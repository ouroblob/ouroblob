use crc_fast::CrcAlgorithm;

/// Returns the CRC32C of the data, several times faster than the crate `crc32c`.
pub fn crc32c(data: &[u8]) -> u32 {
    let crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, data);
    u32::try_from(crc).expect("it has 32 bits")
}

#[cfg(test)]
#[path = "tests/crc.rs"]
mod tests;
