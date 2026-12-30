use bytes::Bytes;

use crate::Bucket;
use crate::Condition;
use crate::Object;
use crate::ObjectList;
use crate::Part;
use crate::PartId;
use crate::PartList;
use crate::Range;
use crate::Upload;
use crate::UploadList;
use crate::WriterOptions;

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
    /// It can't do it right now: the client should try again.
    #[error("the store is busy or away")]
    Unavailable(#[source] Box<dyn std::error::Error>),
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
