use std::collections::BTreeMap;
use std::time::SystemTime;

use bytes::Bytes;
use ouroblob::objects::BucketChange;
use ouroblob::objects::CorsRule;
use ouroblob::objects::ExpiryRule;

/// Why a store can't do what it was asked for.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// There is no such bucket.
    #[error("there is no such bucket")]
    NoBucket,
    /// There is a bucket with that name.
    #[error("the bucket is there already")]
    BucketExists,
    /// The bucket still has objects or uploads.
    #[error("the bucket is not empty")]
    BucketNotEmpty,
    /// There is no such object.
    #[error("there is no such object")]
    NoObject,
    /// There is no such upload (any more).
    #[error("there is no such upload")]
    NoUpload,
    /// The upload has no such part, or one with another etag.
    #[error("there is no such part")]
    NoPart,
    /// The object has none of the bytes of the range.
    #[error("the range is outside the object")]
    OutsideRange,
    /// The [`crate::Condition`] is not true.
    #[error("the condition is not true")]
    ConditionFailed,
    /// Somebody else has written or deleted the object at the same moment, so it isn't
    /// known whether the [`crate::Condition`] was true.
    #[error("the object was changed at the same moment")]
    Conflict,
    /// Others have changed the object at the same moment, again and again. It isn't known
    /// whether this was done: the client should try again.
    #[error("others change the object all the time")]
    Busy,
    /// An older version may still run, which doesn't know it.
    #[error("the cluster can't do this before its upgrade is finished")]
    NotUpgraded,
    /// It has too much to do already: the client should wait before it tries again.
    #[error("the store has too much to do")]
    Overloaded,
    /// It can't do it right now: the client should try again.
    #[error("the store is busy or away")]
    Unavailable(#[source] Box<dyn std::error::Error>),
    /// There is no room for more data.
    #[error("the disks are full")]
    Full,
    /// Anything else. The client only hears that something failed.
    #[error("the store failed")]
    Other(#[source] Box<dyn std::error::Error>),
}

/// What stores the buckets and the objects. The gateway has checked the names, and
/// makes the etags.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Store: 'static {
    /// Writes an object.
    type ObjectWriter: Writer<Written = Object>;
    /// Reads an object.
    type ObjectReader: ObjectReader;
    /// Writes a part of an upload.
    type PartWriter: Writer<Written = Part>;

    /// Makes a bucket. If there is one, it stays, and that is an error.
    async fn bucket_create(&self, bucket: &str) -> Result<(), StoreError>;
    /// Returns a bucket.
    async fn bucket_get(&self, bucket: &str) -> Result<Bucket, StoreError>;
    /// Returns all buckets, in the order of their names.
    async fn bucket_list(&self) -> Result<Vec<Bucket>, StoreError>;
    /// Removes a bucket, which must be empty.
    async fn bucket_delete(&self, bucket: &str) -> Result<(), StoreError>;

    /// Replaces the settings of one kind of a bucket.
    async fn bucket_configure(&self, bucket: &str, change: BucketChange) -> Result<(), StoreError>;

    /// Starts to write an object. The bucket must be there.
    async fn object_writer(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<Self::ObjectWriter, StoreError>;
    /// Opens an object, to read all of it or a range.
    async fn object_reader(
        &self,
        bucket: &str,
        name: &str,
        range: Option<Range>,
    ) -> Result<Self::ObjectReader, StoreError>;
    /// Returns what is known about an object.
    async fn object_head(&self, bucket: &str, name: &str) -> Result<Object, StoreError>;

    /// Makes sure that the next answers about an object are no older than this call. Without
    /// it, they may be what the store remembers, while others have replaced the object. A
    /// request is refused by what the object is only after this.
    async fn object_refresh(&self, bucket: &str, name: &str) -> Result<(), StoreError>;
    /// Lists the objects whose names start with `prefix`, up to `limit` names and
    /// common prefixes together.
    ///
    /// Names with `delimiter` after the prefix are not listed, but what they start
    /// with, up to the delimiter, once. Only names after `start_after` count. If
    /// that is a common prefix itself, those that start with it don't either.
    async fn object_list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ObjectList, StoreError>;
    /// Removes an object, but only if it has this etag, if one is given. If there is no
    /// object, that is fine without an etag.
    async fn object_delete(&self, bucket: &str, name: &str, etag: Option<&str>) -> Result<(), StoreError>;

    /// Replaces the tags of an object, and nothing else of it.
    async fn object_tag(
        &self,
        bucket: &str,
        name: &str,
        tags: BTreeMap<String, String>,
    ) -> Result<(), StoreError>;

    /// Starts an upload in parts, and returns its id. The options have no condition.
    async fn upload_create(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<String, StoreError>;
    /// Starts to write a part, which replaces the one with the same number.
    async fn upload_writer(&self, upload: &Upload, part: u32) -> Result<Self::PartWriter, StoreError>;
    /// Returns these parts, to complete the upload with them. They may also be those of the
    /// object that was already made from the upload.
    async fn upload_parts(&self, upload: &Upload, parts: &[PartId]) -> Result<Vec<Part>, StoreError>;
    /// Makes the object from the parts, in that order, and forgets the upload. If a
    /// part isn't there with its etag, nothing changes.
    async fn upload_complete(
        &self,
        upload: &Upload,
        parts: &[PartId],
        etag: String,
        checksum: Option<String>,
        condition: Option<Condition>,
    ) -> Result<Object, StoreError>;
    /// Forgets an upload and its parts.
    async fn upload_abort(&self, upload: &Upload) -> Result<(), StoreError>;
    /// Lists the uploads of objects whose names start with `prefix`, after the
    /// upload `after`: a name, and an id if some of that name are to come.
    async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        after: Option<(&str, Option<&str>)>,
        limit: usize,
    ) -> Result<UploadList, StoreError>;
    /// Lists the parts of an upload with numbers higher than `after`.
    async fn part_list(&self, upload: &Upload, after: u32, limit: usize) -> Result<PartList, StoreError>;

    /// Waits until what earlier changes still do in the background is done. It is safe to
    /// stop before that.
    async fn until_settled(&self) {}
}

/// Writes an object or a part, which exists only once this is closed. If it is dropped
/// before, nothing is left.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Writer: 'static {
    /// What exists then.
    type Written: 'static;

    /// Adds data to the end.
    async fn write(&mut self, data: Bytes) -> Result<(), StoreError>;
    /// Makes it exist, if the condition is true.
    async fn close(self, etag: String, checksum: Option<String>) -> Result<Self::Written, StoreError>;
}

/// Reads an object, or a range of it.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait ObjectReader: 'static {
    /// Returns what is known about the whole object.
    fn object(&self) -> &Object;
    /// Returns the next piece, or nothing at the end.
    async fn read(&mut self) -> Result<Option<Bytes>, StoreError>;
}

/// A bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bucket {
    /// Its name.
    pub name: String,
    /// When it was made.
    pub created: SystemTime,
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
    /// The tags of the user.
    pub tags: BTreeMap<String, String>,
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
    /// Goes to [`Object::tags`].
    pub tags: BTreeMap<String, String>,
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
#[path = "tests/store.rs"]
mod tests;
