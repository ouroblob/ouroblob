use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::checksum::Algorithm;
use crate::payload::Payload;
use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::sum::Sum;

/// The longest document that a client can send: enough for all parts of an upload, each
/// with a checksum.
const MAX_LENGTH: u64 = 4 << 20;

/// Where a new bucket should be. Anywhere is fine.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct CreateBucketConfiguration {}

/// Which objects to delete.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct Delete {
    #[serde(rename = "Object", default)]
    pub(crate) objects: Vec<ObjectToDelete>,
    /// Whether the client only wants to hear what went wrong.
    #[serde(default)]
    pub(crate) quiet: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct ObjectToDelete {
    pub(crate) key: String,
    pub(crate) version_id: Option<String>,
    #[serde(rename = "ETag")]
    pub(crate) etag: Option<String>,
    pub(crate) last_modified_time: Option<String>,
    pub(crate) size: Option<String>,
}

/// The parts to make an object of.
#[derive(Debug, Deserialize)]
pub(crate) struct CompleteMultipartUpload {
    #[serde(rename = "Part", default)]
    pub(crate) parts: Vec<CompletedPart>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct CompletedPart {
    pub(crate) part_number: u32,
    #[serde(rename = "ETag")]
    pub(crate) etag: String,
    #[serde(rename = "ChecksumCRC32")]
    pub(crate) crc32: Option<String>,
    #[serde(rename = "ChecksumCRC32C")]
    pub(crate) crc32c: Option<String>,
    #[serde(rename = "ChecksumCRC64NVME")]
    pub(crate) crc64nvme: Option<String>,
    #[serde(rename = "ChecksumSHA1")]
    pub(crate) sha1: Option<String>,
    #[serde(rename = "ChecksumSHA256")]
    pub(crate) sha256: Option<String>,
}

impl CompletedPart {
    /// Returns the checksums that the client says the part has.
    pub(crate) fn sums(&self) -> impl Iterator<Item = Sum> {
        let values = [
            (Algorithm::Crc32, &self.crc32),
            (Algorithm::Crc32c, &self.crc32c),
            (Algorithm::Crc64Nvme, &self.crc64nvme),
            (Algorithm::Sha1, &self.sha1),
            (Algorithm::Sha256, &self.sha256),
        ];
        values.into_iter().filter_map(|(algorithm, value)| Some(Sum { algorithm, value: value.clone()? }))
    }
}

/// Reads a document from the body of a request.
pub(crate) async fn read<T: DeserializeOwned>(payload: Payload<'_>) -> Result<T, S3Error> {
    parse(&payload.read_all(MAX_LENGTH).await?)
}

fn parse<T: DeserializeOwned>(document: &[u8]) -> Result<T, S3Error> {
    quick_xml::de::from_reader(document)
        .map_err(|_| malformed("The XML is not valid, or has the wrong elements."))
}

pub(crate) fn malformed(message: &'static str) -> S3Error {
    S3Error::new(Code::MalformedXML, message)
}
