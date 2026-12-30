use std::fmt::Display;
use std::fmt::Write;

use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::checksum::Algorithm;
use crate::checksum::Sum;
use crate::payload::Payload;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

/// What each document starts with.
pub(crate) const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";

/// A document in XML, as it is written.
#[derive(Debug)]
pub(crate) struct Xml(String);

impl Xml {
    /// Writes a document whose elements are those of S3.
    pub(crate) fn document(root: &str, fill: impl FnOnce(&mut Self)) -> String {
        let mut xml = Self::start();
        let tag = format!("{root} xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"");
        xml.nest(&tag, root, fill);
        xml.0
    }

    /// Writes a document with only text.
    pub(crate) fn text_document(root: &str, text: &str) -> String {
        Self::document(root, |xml| xml.escape(text))
    }

    /// Writes a document without a namespace, as errors are.
    pub(crate) fn plain_document(root: &str, fill: impl FnOnce(&mut Self)) -> String {
        let mut xml = Self::start();
        xml.element(root, fill);
        xml.0
    }

    fn start() -> Self {
        Self(DECLARATION.to_owned())
    }

    /// Writes an element with others in it.
    pub(crate) fn element(&mut self, name: &str, fill: impl FnOnce(&mut Self)) {
        self.nest(name, name, fill);
    }

    fn nest(&mut self, start: &str, name: &str, fill: impl FnOnce(&mut Self)) {
        self.0 += &format!("<{start}>");
        fill(self);
        self.0 += &format!("</{name}>");
    }

    /// Writes an element with text in it.
    pub(crate) fn text(&mut self, name: &str, text: impl Display) {
        self.element(name, |xml| xml.escape(text));
    }

    /// Writes an element with others in it, and with attributes in its start.
    pub(crate) fn element_with(&mut self, name: &str, attributes: &str, fill: impl FnOnce(&mut Self)) {
        self.nest(&format!("{name} {attributes}"), name, fill);
    }

    fn escape(&mut self, text: impl Display) {
        write!(Escaped(&mut self.0), "{text}").expect("a string takes everything");
    }
}

/// Escapes what is special in XML, and the control characters. Most of those are not
/// allowed even then, but S3 writes them like this too.
struct Escaped<'a>(&'a mut String);

impl Write for Escaped<'_> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        for character in text.chars() {
            match character {
                '&' => self.0.push_str("&amp;"),
                '<' => self.0.push_str("&lt;"),
                '>' => self.0.push_str("&gt;"),
                '"' => self.0.push_str("&quot;"),
                '\0'..' ' | '\x7f' => write!(self.0, "&#x{:x};", u32::from(character))?,
                _ => self.0.push(character),
            }
        }
        Ok(())
    }
}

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

#[cfg(test)]
#[path = "tests/xml.rs"]
mod tests;
