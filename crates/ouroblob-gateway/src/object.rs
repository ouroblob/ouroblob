use std::collections::BTreeMap;
use std::time::SystemTime;

/// A bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bucket {
    /// Its name.
    pub name: String,
    /// When it was made.
    pub created: SystemTime,
}

/// What is known about an object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    /// How many bytes it has.
    pub size: u64,
    /// The etag that its writer gave, without quotes.
    pub etag: String,
    /// The checksum that its writer gave: a text that only the gateway understands.
    pub checksum: Option<String>,
    /// When it was written.
    pub modified: SystemTime,
    /// The HTTP headers that were stored with it. The names are in lower case.
    pub headers: BTreeMap<String, String>,
    /// The metadata of the user. The names are in lower case, without `x-amz-meta-`.
    pub metadata: BTreeMap<String, String>,
    /// The parts that it was made of, or none if it was written at once.
    pub parts: Vec<ObjectPart>,
}

/// A part that an object was made of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectPart {
    /// Its number in the upload.
    pub number: u32,
    /// How many bytes it has.
    pub size: u64,
    /// The checksum that its writer gave.
    pub checksum: Option<String>,
}

/// What to store with an object, and when.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriterOptions {
    /// Goes to [`Object::headers`].
    pub headers: BTreeMap<String, String>,
    /// Goes to [`Object::metadata`].
    pub metadata: BTreeMap<String, String>,
    /// What must be true when the object is about to exist.
    pub condition: Option<Condition>,
}

/// What must be true of the object that a new one replaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    /// There is none.
    Absent,
    /// It has this etag.
    Etag(String),
}

/// A part of an object, as a client asks for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Range {
    /// From this offset to the end.
    From(u64),
    /// From the first offset to the second one, with both of them. The object may
    /// end before.
    Between(u64, u64),
    /// This many bytes at the end, or all if it has fewer.
    Last(u64),
}

impl Range {
    /// Returns the bytes that it means of an object of `size`, if there are any.
    pub fn resolve(self, size: u64) -> Option<std::ops::Range<u64>> {
        let range = match self {
            Self::From(first) => first..size,
            Self::Between(first, last) => first..size.min(last.saturating_add(1)),
            Self::Last(length) => size.saturating_sub(length)..size,
        };
        (!range.is_empty()).then_some(range)
    }
}

/// An object in a list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectEntry {
    /// Its name.
    pub name: String,
    /// How many bytes it has.
    pub size: u64,
    /// Its etag.
    pub etag: String,
    /// When it was written.
    pub modified: SystemTime,
}

/// A page of a list of objects.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectList {
    /// The objects, in the order of the bytes of their names.
    pub objects: Vec<ObjectEntry>,
    /// The common prefixes, each up to its delimiter, in the same order.
    pub prefixes: Vec<String>,
    /// If there is more, what the next page starts after: the last name or prefix.
    pub next: Option<String>,
}

/// An upload in parts that isn't complete yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Upload {
    /// The bucket of the object.
    pub bucket: String,
    /// The name of the object.
    pub name: String,
    /// What the store calls the upload.
    pub id: String,
}

/// An upload in a list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadEntry {
    /// The name of the object.
    pub name: String,
    /// What the store calls the upload.
    pub id: String,
    /// When it was made.
    pub created: SystemTime,
}

/// A page of a list of uploads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UploadList {
    /// The uploads, in the order of their names and then of their ids.
    pub uploads: Vec<UploadEntry>,
    /// Whether there are more after them.
    pub more: bool,
}

/// A part of an upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    /// Its number, from 1.
    pub number: u32,
    /// How many bytes it has.
    pub size: u64,
    /// Its etag.
    pub etag: String,
    /// The checksum that its writer gave: a text that only the gateway understands.
    pub checksum: Option<String>,
    /// When it was written.
    pub modified: SystemTime,
}

/// A page of a list of parts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartList {
    /// The parts, in the order of their numbers.
    pub parts: Vec<Part>,
    /// Whether there are more after them.
    pub more: bool,
}

/// A part that an object is made of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartId {
    /// Its number.
    pub number: u32,
    /// Its etag.
    pub etag: String,
}

#[cfg(test)]
#[path = "tests/object.rs"]
mod tests;
