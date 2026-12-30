use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::payload::Payload;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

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
