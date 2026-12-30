use std::fmt;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use crc_fast::CrcAlgorithm;
use hyper::HeaderMap;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;

use crate::checksum::Algorithm;
use crate::checksum::Checksum;
use crate::xml::Xml;

/// A checksum of an object or a part, as it is stored and sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Sum {
    pub(crate) algorithm: Algorithm,
    /// In base64. One that is made of those of the parts has a `-` and their number after
    /// it.
    pub(crate) value: String,
}

/// It is stored as this text, such as `CRC32:NhCmhg==`.
impl fmt::Display for Sum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.algorithm.name(), self.value)
    }
}

impl Sum {
    /// Reads a stored one.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (name, value) = text.split_once(':')?;
        Some(Self { algorithm: Algorithm::parse(name).ok()?, value: value.to_owned() })
    }

    pub(crate) fn of_bytes(algorithm: Algorithm, bytes: &[u8]) -> Self {
        Self { algorithm, value: BASE64_STANDARD.encode(bytes) }
    }

    /// Returns what S3 calls its type: of the whole data, or of the checksums of the parts.
    pub(crate) fn kind(&self) -> &'static str {
        if self.value.contains('-') { "COMPOSITE" } else { "FULL_OBJECT" }
    }

    /// Writes the elements that have it and its type.
    pub(crate) fn write_xml(&self, xml: &mut Xml) {
        self.write_value(xml);
        xml.text("ChecksumType", self.kind());
    }

    /// Writes the element that has it.
    pub(crate) fn write_value(&self, xml: &mut Xml) {
        xml.text(&format!("Checksum{}", self.algorithm.name()), &self.value);
    }

    /// Writes the headers that have it.
    pub(crate) fn write(&self, headers: &mut HeaderMap) {
        let name = HeaderName::try_from(self.algorithm.header()).expect("it is a name");
        if let Ok(value) = HeaderValue::try_from(&self.value) {
            headers.insert(name, value);
            headers.insert("x-amz-checksum-type", HeaderValue::from_static(self.kind()));
        }
    }

    /// Makes that of an object from those of its parts and their sizes, if all of them have
    /// one of the same kind.
    pub(crate) fn of_parts(parts: &[(Self, u64)], is_composite: bool) -> Option<Self> {
        let algorithm = parts.first()?.0.algorithm;
        if parts.iter().any(|(sum, _)| sum.algorithm != algorithm) {
            return None;
        }
        let bytes = parts.iter().map(|(sum, _)| BASE64_STANDARD.decode(&sum.value).ok());
        let bytes = bytes.collect::<Option<Vec<_>>>()?;
        if is_composite {
            let mut checksum = Checksum::new(algorithm, None);
            bytes.iter().for_each(|sum| checksum.update(sum));
            let sum = checksum.finish();
            return Some(Self { value: format!("{}-{}", sum.value, parts.len()), ..sum });
        }
        let crc = algorithm.crc()?;
        let mut sums = bytes.iter().zip(parts).map(|(sum, (_, size))| (number(sum), *size));
        let (first, _) = sums.next()?;
        let whole = sums.fold(first, |whole, (sum, size)| crc_fast::checksum_combine(crc, whole, sum, size));
        Some(Self::of_crc(algorithm, whole))
    }

    pub(crate) fn of_crc(algorithm: Algorithm, crc: u64) -> Self {
        let bytes = crc.to_be_bytes();
        // The others have 32 bits
        let start = if algorithm.crc() == Some(CrcAlgorithm::Crc64Nvme) { 0 } else { 4 };
        Self::of_bytes(algorithm, &bytes[start..])
    }
}

/// Reads up to 8 bytes as a number.
fn number(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |number, byte| number << 8 | u64::from(*byte))
}

#[cfg(test)]
#[path = "tests/sum.rs"]
mod tests;
