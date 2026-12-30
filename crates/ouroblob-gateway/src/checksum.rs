use std::fmt;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use crc_fast::CrcAlgorithm;
use hyper::HeaderMap;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;
use sha1::Sha1;
use sha2::Digest;
use sha2::Sha256;

use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::xml::Xml;

const HEADER_PREFIX: &str = "x-amz-checksum-";
/// Headers that start like a checksum, but have none.
const OTHER_HEADERS: [&str; 3] = ["algorithm", "mode", "type"];

/// The checksums that clients can send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Algorithm {
    Crc32,
    Crc32c,
    Crc64Nvme,
    Sha1,
    Sha256,
}

impl Algorithm {
    /// Returns its name as S3 writes it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Crc32 => "CRC32",
            Self::Crc32c => "CRC32C",
            Self::Crc64Nvme => "CRC64NVME",
            Self::Sha1 => "SHA1",
            Self::Sha256 => "SHA256",
        }
    }

    pub(crate) fn parse(name: &str) -> Result<Self, S3Error> {
        let mut all = [Self::Crc32, Self::Crc32c, Self::Crc64Nvme, Self::Sha1, Self::Sha256].into_iter();
        let unknown = || S3Error::not_implemented("This checksum algorithm");
        all.find(|algorithm| algorithm.name().eq_ignore_ascii_case(name)).ok_or_else(unknown)
    }

    /// Returns which CRC it is, if it is one.
    pub(crate) fn crc(self) -> Option<CrcAlgorithm> {
        match self {
            Self::Crc32 => Some(CrcAlgorithm::Crc32IsoHdlc),
            Self::Crc32c => Some(CrcAlgorithm::Crc32Iscsi),
            Self::Crc64Nvme => Some(CrcAlgorithm::Crc64Nvme),
            Self::Sha1 | Self::Sha256 => None,
        }
    }

    /// Returns the name of its header.
    pub(crate) fn header(self) -> String {
        format!("{HEADER_PREFIX}{}", self.name().to_ascii_lowercase())
    }
}

/// Makes a checksum, and compares it with the one that the client sends.
#[derive(Debug)]
pub(crate) struct Checksum {
    pub(crate) algorithm: Algorithm,
    /// What it should be, unless the client sends it in a trailer.
    expected: Option<String>,
    hasher: Hasher,
}

#[derive(Debug)]
enum Hasher {
    Crc(crc_fast::Digest),
    Sha1(Sha1),
    Sha256(Sha256),
}

impl Checksum {
    /// Returns the checksum in the headers, if there is one.
    pub(crate) fn in_headers(headers: &HeaderMap) -> Result<Option<Sum>, S3Error> {
        let mut found = Vec::new();
        for (name, value) in headers {
            if let Some(name) = name.as_str().strip_prefix(HEADER_PREFIX)
                && !OTHER_HEADERS.contains(&name)
            {
                let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
                found.push(Sum { algorithm: Algorithm::parse(name)?, value });
            }
        }
        if found.len() > 1 {
            return Err(only_one());
        }
        Ok(found.pop())
    }

    /// Returns the checksum that the client sends in a header or in a trailer, if it does.
    pub(crate) fn find(headers: &HeaderMap) -> Result<Option<Self>, S3Error> {
        let sums = Self::in_headers(headers)?.into_iter();
        let mut found: Vec<_> = sums.map(|sum| Self::new(sum.algorithm, Some(sum.value))).collect();
        let trailers = headers.get_all("x-amz-trailer").iter().filter_map(|names| names.to_str().ok());
        for name in trailers.flat_map(|names| names.split(',')) {
            if let Some(name) = name.trim().to_ascii_lowercase().strip_prefix(HEADER_PREFIX) {
                found.push(Self::new(Algorithm::parse(name)?, None));
            }
        }
        if found.len() > 1 {
            return Err(only_one());
        }
        Ok(found.pop())
    }

    /// `expected` is what it should be, unless a trailer says that or nothing does.
    pub(crate) fn new(algorithm: Algorithm, expected: Option<String>) -> Self {
        let hasher = match (algorithm.crc(), algorithm) {
            (Some(crc), _) => Hasher::Crc(crc_fast::Digest::new(crc)),
            (None, Algorithm::Sha1) => Hasher::Sha1(Sha1::new()),
            (None, _) => Hasher::Sha256(Sha256::new()),
        };
        Self { algorithm, expected, hasher }
    }

    pub(crate) fn update(&mut self, data: &[u8]) {
        match &mut self.hasher {
            Hasher::Crc(digest) => digest.update(data),
            Hasher::Sha1(hash) => hash.update(data),
            Hasher::Sha256(hash) => hash.update(data),
        }
    }

    /// Returns the checksum of the data, without comparing it.
    pub(crate) fn finish(self) -> Sum {
        match self.hasher {
            Hasher::Crc(digest) => Sum::of_crc(self.algorithm, digest.finalize()),
            Hasher::Sha1(hash) => Sum::of_bytes(self.algorithm, &hash.finalize()),
            Hasher::Sha256(hash) => Sum::of_bytes(self.algorithm, &hash.finalize()),
        }
    }

    /// Returns the checksum, once it was compared. `trailer` returns a trailer
    /// by its name.
    pub(crate) fn check<'a>(self, trailer: impl FnOnce(&str) -> Option<&'a str>) -> Result<Sum, S3Error> {
        let expected = self.expected.clone().or_else(|| trailer(&self.algorithm.header()).map(str::to_owned));
        let Some(expected) = expected else {
            return Err(S3Error::new(
                Code::MalformedTrailerError,
                "The trailer with the checksum is missing.",
            ));
        };
        let sum = self.finish();
        if expected != sum.value {
            let message = format!("The {} does not match the one of the data.", sum.algorithm.name());
            return Err(S3Error::new(Code::BadDigest, message));
        }
        Ok(sum)
    }
}

fn only_one() -> S3Error {
    S3Error::new(Code::InvalidRequest, "Only one x-amz-checksum- header is allowed.")
}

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
#[path = "tests/checksum.rs"]
mod tests;
