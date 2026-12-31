use std::ops::Range;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use ouroblob_catalog::BucketRecord;
use ouroblob_catalog::Contents;
use ouroblob_catalog::CorsRule;
use ouroblob_catalog::ExpiryRule;
use ouroblob_catalog::Headers;
use ouroblob_catalog::NewPart;
use ouroblob_catalog::ObjectPage;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::PartRecord;
use ouroblob_catalog::PartRef;
use ouroblob_types::Uuid;

/// A bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bucket {
    /// Its name.
    pub name: String,
    /// When it was created.
    pub created: SystemTime,
    /// How many copies there are of what is in it.
    pub replicas: u32,
    /// Which pages of other origins may use it.
    pub cors: Vec<CorsRule>,
    /// Which objects and uploads are deleted once they are old.
    pub expiry: Vec<ExpiryRule>,
}

/// What is known about an object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    /// How many bytes it has.
    pub size: u64,
    /// The entity tag that its writer gave.
    pub etag: String,
    /// The checksum that its writer gave.
    pub checksum: Option<String>,
    /// When it was written.
    pub created: SystemTime,
    /// The content type and other headers.
    pub headers: Headers,
    /// What the user says about it.
    pub metadata: Headers,
    /// What the user has sorted it by.
    pub tags: Headers,
    /// The parts that it was made of, or none if it was written at once.
    pub parts: Vec<PartRef>,
}

/// A page of a list of objects.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectList {
    /// The objects with their names, in the order of the bytes of the names.
    pub objects: Vec<(String, Object)>,
    /// The common prefixes, each up to and with the delimiter.
    pub prefixes: Vec<String>,
    /// If there is more, what the next page starts after.
    pub next: Option<String>,
}

/// An upload of an object in parts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Upload {
    /// The bucket of the object.
    pub bucket: String,
    /// The name of the object.
    pub name: String,
    /// Tells it from other uploads.
    pub id: Uuid,
}

/// An upload in a list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadEntry {
    /// The upload.
    pub upload: Upload,
    /// When it was started.
    pub created: SystemTime,
}

/// A part of an upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    /// Its number, from 1.
    pub number: u32,
    /// How many bytes it has.
    pub size: u64,
    /// The entity tag that its writer gave.
    pub etag: String,
    /// The checksum that its writer gave.
    pub checksum: Option<String>,
    /// When it was written.
    pub created: SystemTime,
}

impl Bucket {
    pub(crate) fn new(name: String, record: BucketRecord) -> Self {
        let BucketRecord { created_ms, replicas, cors, expiry, .. } = record;
        Self { name, created: time(created_ms), replicas, cors, expiry }
    }
}

impl From<ObjectRecord> for Object {
    fn from(record: ObjectRecord) -> Self {
        let ObjectRecord { size, etag, checksum, created_ms, headers, metadata, tags, contents, .. } = record;
        let parts = match contents {
            Contents::Chunks(_) => Vec::new(),
            Contents::Parts { parts, .. } => parts,
        };
        Self { size, etag, checksum, created: time(created_ms), headers, metadata, tags, parts }
    }
}

impl From<ObjectPage> for ObjectList {
    fn from(page: ObjectPage) -> Self {
        let objects = page.objects.into_iter().map(|(name, record)| (name, record.into())).collect();
        Self { objects, prefixes: page.prefixes, next: page.next }
    }
}

impl Part {
    pub(crate) fn new(number: u32, record: PartRecord) -> Self {
        let NewPart { size, etag, checksum, .. } = record.part;
        Self { number, size, etag, checksum, created: time(record.created_ms) }
    }
}

/// The last millisecond of the year 9999. Later ones, as in a damaged record, can't be written
/// as a date.
const LAST_MS: u64 = 253_402_300_799_999;

/// Returns the time that is so many milliseconds after 1970.
pub(crate) fn time(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms.min(LAST_MS))
}

/// What to store with an object, and when.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriterOptions {
    /// The content type and other headers that are returned with it.
    pub headers: Headers,
    /// What the user says about it.
    pub metadata: Headers,
    /// What the user has sorted it by.
    pub tags: Headers,
    /// What must be true at the moment when the object starts to exist.
    pub condition: Option<Condition>,
}

/// What must be true of the object that a new one replaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    /// There is none.
    IfNotExists,
    /// It has this etag.
    IfMatch(String),
}

impl Condition {
    /// Says it as the catalog wants it.
    pub(crate) fn of(condition: Option<&Self>) -> ouroblob_catalog::Condition<'_> {
        match condition {
            None => ouroblob_catalog::Condition::None,
            Some(Self::IfNotExists) => ouroblob_catalog::Condition::IfNotExists,
            Some(Self::IfMatch(etag)) => ouroblob_catalog::Condition::IfMatch(etag),
        }
    }
}

/// What to read of an object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReaderOptions {
    /// The bytes, or all if it is not set.
    pub range: Option<ByteRange>,
}

/// Some bytes of an object, which can end before the range does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ByteRange {
    /// From this one to the end.
    From(u64),
    /// From the first number to before the second one.
    Within(Range<u64>),
    /// So many at the end.
    Last(u64),
}

impl ByteRange {
    /// Returns which bytes of an object of `size` it means, if there are any.
    pub fn resolve(&self, size: u64) -> Option<Range<u64>> {
        let range = match self {
            Self::From(start) => *start..size,
            Self::Within(range) => range.start..range.end.min(size),
            Self::Last(length) => size.saturating_sub(*length)..size,
        };
        (!range.is_empty()).then_some(range)
    }
}

/// What an object gets that is uploaded in parts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UploadOptions {
    /// The content type and other headers that are returned with it.
    pub headers: Headers,
    /// What the user says about it.
    pub metadata: Headers,
    /// What the user has sorted it by.
    pub tags: Headers,
}

#[cfg(test)]
#[path = "tests/object.rs"]
mod tests;
