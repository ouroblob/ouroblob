use std::fmt::Display;
use std::fmt::Write;

use ouroblob::objects::CorsRule;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde::de::IgnoredAny;

use crate::answer::Code;
use crate::answer::S3Error;
use crate::checksum::Algorithm;
use crate::checksum::Sum;
use crate::payload::Payload;

/// What each document starts with.
pub(crate) const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";

/// A document in XML, as it is written.
#[derive(Debug)]
pub(crate) struct Xml(String);

impl Xml {
    /// Writes a document whose elements are those of S3.
    pub(crate) fn document(root: &str, fill: impl FnOnce(&mut Self)) -> String {
        let mut xml = Self(DECLARATION.to_owned());
        let tag = format!("{root} xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"");
        xml.nest(&tag, root, fill);
        xml.0
    }

    /// Writes a document without a namespace, as errors are.
    pub(crate) fn plain_document(root: &str, fill: impl FnOnce(&mut Self)) -> String {
        let mut xml = Self(DECLARATION.to_owned());
        xml.element(root, fill);
        xml.0
    }

    /// Writes an element with others in it.
    pub(crate) fn element(&mut self, name: &str, fill: impl FnOnce(&mut Self)) {
        self.nest(name, name, fill);
    }

    /// Writes an element with others in it. `start` is what its start has: the name, and maybe
    /// attributes.
    pub(crate) fn nest(&mut self, start: &str, name: &str, fill: impl FnOnce(&mut Self)) {
        self.0 += &format!("<{start}>");
        fill(self);
        self.0 += &format!("</{name}>");
    }

    /// Writes an element with text in it.
    pub(crate) fn text(&mut self, name: &str, text: impl Display) {
        self.element(name, |xml| xml.escape(text));
    }

    /// Writes text into the element that is open.
    pub(crate) fn escape(&mut self, text: impl Display) {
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
/// The longest one with settings of a bucket.
const MAX_SETTINGS: u64 = 64 << 10;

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

/// The tags of an object.
#[derive(Debug, Deserialize)]
pub(crate) struct Tagging {
    #[serde(rename = "TagSet")]
    pub(crate) set: TagSet,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct TagSet {
    #[serde(rename = "Tag", default)]
    pub(crate) tags: Vec<Tag>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct Tag {
    pub(crate) key: String,
    pub(crate) value: String,
}

/// Which pages of other origins may use a bucket.
#[derive(Debug, Deserialize)]
pub(crate) struct CorsConfiguration {
    #[serde(rename = "CORSRule", default)]
    pub(crate) rules: Vec<CorsRuleElement>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CorsRuleElement {
    #[serde(rename = "ID")]
    id: Option<String>,
    #[serde(rename = "AllowedOrigin", default)]
    origins: Vec<String>,
    #[serde(rename = "AllowedMethod", default)]
    methods: Vec<String>,
    #[serde(rename = "AllowedHeader", default)]
    headers: Vec<String>,
    #[serde(rename = "ExposeHeader", default)]
    exposed: Vec<String>,
    #[serde(rename = "MaxAgeSeconds")]
    max_age: Option<u32>,
}

impl From<CorsRuleElement> for CorsRule {
    fn from(rule: CorsRuleElement) -> Self {
        let CorsRuleElement { id, origins, methods, headers, exposed, max_age } = rule;
        Self { id, origins, methods, headers, exposed, max_age }
    }
}

/// When objects and uploads of a bucket are deleted.
#[derive(Debug, Deserialize)]
pub(crate) struct LifecycleConfiguration {
    #[serde(rename = "Rule", default)]
    pub(crate) rules: Vec<LifecycleRule>,
}

/// To leave out what isn't known would delete too much, so that is an error here.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub(crate) struct LifecycleRule {
    #[serde(rename = "ID")]
    pub(crate) id: Option<String>,
    pub(crate) status: String,
    pub(crate) prefix: Option<String>,
    pub(crate) filter: Option<Filter>,
    pub(crate) expiration: Option<Expiration>,
    #[serde(rename = "AbortIncompleteMultipartUpload")]
    pub(crate) abort: Option<Abort>,
    #[serde(rename = "Transition", default)]
    pub(crate) transitions: Vec<IgnoredAny>,
    #[serde(rename = "NoncurrentVersionTransition", default)]
    pub(crate) old_transitions: Vec<IgnoredAny>,
    #[serde(rename = "NoncurrentVersionExpiration", default)]
    pub(crate) old_expirations: Vec<IgnoredAny>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub(crate) struct Filter {
    pub(crate) prefix: Option<String>,
    pub(crate) tag: Option<Tag>,
    #[serde(rename = "ObjectSizeGreaterThan")]
    pub(crate) larger_than: Option<u64>,
    #[serde(rename = "ObjectSizeLessThan")]
    pub(crate) smaller_than: Option<u64>,
    pub(crate) and: Option<And>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub(crate) struct And {
    pub(crate) prefix: Option<String>,
    #[serde(rename = "Tag", default)]
    pub(crate) tags: Vec<Tag>,
    #[serde(rename = "ObjectSizeGreaterThan")]
    pub(crate) larger_than: Option<u64>,
    #[serde(rename = "ObjectSizeLessThan")]
    pub(crate) smaller_than: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub(crate) struct Expiration {
    pub(crate) days: Option<u32>,
    pub(crate) date: Option<String>,
    #[serde(rename = "ExpiredObjectDeleteMarker")]
    pub(crate) delete_marker: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Abort {
    #[serde(rename = "DaysAfterInitiation")]
    pub(crate) days: u32,
}

/// Reads settings of a bucket from the body of a request. They must be short, as they are
/// read whenever the bucket is.
pub(crate) async fn read_settings<T: DeserializeOwned>(payload: Payload<'_>) -> Result<T, S3Error> {
    if payload.size() > MAX_SETTINGS {
        return Err(S3Error::new(Code::MaxMessageLengthExceeded, "The settings can have up to 64 KiB."));
    }
    read(payload).await
}

/// Reads a document from the body of a request.
pub(crate) async fn read<T: DeserializeOwned>(mut payload: Payload<'_>) -> Result<T, S3Error> {
    if payload.size() > MAX_LENGTH {
        return Err(S3Error::new(Code::MaxMessageLengthExceeded, "The request is too long."));
    }
    let mut document = Vec::new();
    while let Some(data) = payload.read().await? {
        document.extend_from_slice(&data);
    }
    payload.finish().await?;
    quick_xml::de::from_reader(document.as_slice())
        .map_err(|_| malformed("The XML is not valid, or has the wrong elements."))
}

pub(crate) fn malformed(message: &'static str) -> S3Error {
    S3Error::new(Code::MalformedXML, message)
}

#[cfg(test)]
#[path = "tests/xml.rs"]
mod tests;
