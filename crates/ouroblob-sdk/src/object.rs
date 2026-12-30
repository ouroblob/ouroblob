use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use ouroblob_catalog::BucketRecord;
use ouroblob_catalog::Contents;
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
    pub(crate) fn new(name: String, record: &BucketRecord) -> Self {
        Self { name, created: time(record.created_ms), replicas: record.replicas }
    }
}

impl From<ObjectRecord> for Object {
    fn from(record: ObjectRecord) -> Self {
        let ObjectRecord { size, etag, checksum, created_ms, headers, metadata, contents, .. } = record;
        let parts = match contents {
            Contents::Chunks(_) => Vec::new(),
            Contents::Parts { parts, .. } => parts,
        };
        Self { size, etag, checksum, created: time(created_ms), headers, metadata, parts }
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

/// Returns the time that is so many milliseconds after 1970.
pub(crate) fn time(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}
