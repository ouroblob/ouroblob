use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use crc_fast::CrcAlgorithm;
use hyper::HeaderMap;
use sha1::Sha1;
use sha2::Digest;
use sha2::Sha256;

use crate::s3_error::Code;
use crate::s3_error::S3Error;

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
    Crc(CrcAlgorithm, crc_fast::Digest),
    Sha1(Sha1),
    Sha256(Sha256),
}

impl Checksum {
    /// Returns the checksum that the client sends in a header or in a trailer, if it does.
    pub(crate) fn find(headers: &HeaderMap) -> Result<Option<Self>, S3Error> {
        let mut found = Vec::new();
        for (name, value) in headers {
            if let Some(name) = name.as_str().strip_prefix(HEADER_PREFIX)
                && !OTHER_HEADERS.contains(&name)
            {
                let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
                found.push(Self::new(Algorithm::parse(name)?, Some(value)));
            }
        }
        let trailers = headers.get_all("x-amz-trailer").iter().filter_map(|names| names.to_str().ok());
        for name in trailers.flat_map(|names| names.split(',')) {
            if let Some(name) = name.trim().to_ascii_lowercase().strip_prefix(HEADER_PREFIX) {
                found.push(Self::new(Algorithm::parse(name)?, None));
            }
        }
        if found.len() > 1 {
            return Err(S3Error::new(Code::InvalidRequest, "Only one x-amz-checksum- header is allowed."));
        }
        Ok(found.pop())
    }

    fn new(algorithm: Algorithm, expected: Option<String>) -> Self {
        let crc = |algorithm| Hasher::Crc(algorithm, crc_fast::Digest::new(algorithm));
        let hasher = match algorithm {
            Algorithm::Crc32 => crc(CrcAlgorithm::Crc32IsoHdlc),
            Algorithm::Crc32c => crc(CrcAlgorithm::Crc32Iscsi),
            Algorithm::Crc64Nvme => crc(CrcAlgorithm::Crc64Nvme),
            Algorithm::Sha1 => Hasher::Sha1(Sha1::new()),
            Algorithm::Sha256 => Hasher::Sha256(Sha256::new()),
        };
        Self { algorithm, expected, hasher }
    }

    pub(crate) fn update(&mut self, data: &[u8]) {
        match &mut self.hasher {
            Hasher::Crc(_, digest) => digest.update(data),
            Hasher::Sha1(hash) => hash.update(data),
            Hasher::Sha256(hash) => hash.update(data),
        }
    }

    /// Returns the checksum as text, once it was compared. `trailer` returns a trailer
    /// by its name.
    pub(crate) fn check<'a>(self, trailer: impl FnOnce(&str) -> Option<&'a str>) -> Result<String, S3Error> {
        let algorithm = self.algorithm;
        let sum = match self.hasher {
            Hasher::Crc(CrcAlgorithm::Crc64Nvme, digest) => digest.finalize().to_be_bytes().to_vec(),
            Hasher::Crc(_, digest) => digest.finalize().to_be_bytes()[4..].to_vec(),
            Hasher::Sha1(hash) => hash.finalize().to_vec(),
            Hasher::Sha256(hash) => hash.finalize().to_vec(),
        };
        let sum = BASE64_STANDARD.encode(sum);
        let expected = self.expected.or_else(|| trailer(&algorithm.header()).map(str::to_owned));
        let Some(expected) = expected else {
            return Err(S3Error::new(
                Code::MalformedTrailerError,
                "The trailer with the checksum is missing.",
            ));
        };
        if expected != sum {
            let message = format!("The {} does not match the one of the data.", algorithm.name());
            return Err(S3Error::new(Code::BadDigest, message));
        }
        Ok(sum)
    }
}

#[cfg(test)]
#[path = "tests/checksum.rs"]
mod tests;
