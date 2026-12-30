use crc_fast::CrcAlgorithm;
use hyper::HeaderMap;
use sha1::Sha1;
use sha2::Digest;
use sha2::Sha256;

use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::sum::Sum;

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

#[cfg(test)]
#[path = "tests/checksum.rs"]
mod tests;
