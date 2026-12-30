use std::ops::Range;

const CHUNK: u64 = 8 << 20;

/// What a version of an object has. It can be made again from the number, so nobody has to
/// keep it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Content {
    /// The number of the version.
    pub version: u64,
    /// How many bytes it has. It is never empty, or it could be any version.
    pub size: u64,
    /// If it is uploaded in two parts, how many bytes are in the first one.
    pub first_part: Option<u64>,
}

impl Content {
    /// Returns that of a version. Most are small, some have more than one chunk, and some
    /// are in parts, of which the first has at least so many bytes.
    pub fn of(version: u64, least_part: u64) -> Self {
        let random = mix(version);
        let size = 8 + (random >> 32) % (1 << (random % 17));
        match (random >> 8) % 32 {
            0 => Self { version, size: size + CHUNK - 100, first_part: None },
            1..=6 => Self { version, size: least_part + size, first_part: Some(least_part + size / 2) },
            _ => Self { version, size, first_part: None },
        }
    }

    /// Returns some of its bytes. No two versions have the same first ones.
    pub fn bytes(self, range: Range<u64>) -> Vec<u8> {
        let words = (range.start / 8..range.end.div_ceil(8))
            .flat_map(|word| mix(self.version ^ (word << 40)).to_le_bytes());
        let mut bytes: Vec<u8> = words.skip((range.start % 8) as usize).collect();
        bytes.truncate((range.end - range.start) as usize);
        bytes
    }
}

/// Makes a number that looks random. No two numbers become the same.
fn mix(number: u64) -> u64 {
    let number = (number ^ (number >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let number = (number ^ (number >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    number ^ (number >> 31)
}

#[cfg(test)]
#[path = "tests/content.rs"]
mod tests;
