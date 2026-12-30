use bytes::Bytes;

use crate::Bucket;
use crate::Object;
use crate::ObjectList;
use crate::Range;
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
    /// The bucket still has objects.
    #[error("the bucket is not empty")]
    BucketNotEmpty,
    /// There is no such object.
    #[error("there is no such object")]
    NoObject,
    /// The object has none of the bytes of the range.
    #[error("the range is outside the object")]
    OutsideRange,
    /// The [`crate::Condition`] is not true.
    #[error("the condition is not true")]
    ConditionFailed,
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
    type ObjectWriter: ObjectWriter;
    /// Reads an object.
    type ObjectReader: ObjectReader;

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
    /// Removes an object. If there is none, that is fine.
    async fn object_delete(&self, bucket: &str, name: &str) -> Result<(), StoreError>;
}

/// Writes an object, which exists only once this is closed. If it is dropped before,
/// nothing is left.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait ObjectWriter {
    /// Adds data to the end.
    async fn write(&mut self, data: Bytes) -> Result<(), StoreError>;
    /// Makes the object exist, if the condition is true.
    async fn close(self, etag: String) -> Result<Object, StoreError>;
}

/// Reads an object, or a range of it.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait ObjectReader: 'static {
    /// Returns what is known about the whole object.
    fn object(&self) -> &Object;
    /// Returns the next piece, or nothing at the end.
    async fn read(&mut self) -> Result<Option<Bytes>, StoreError>;
}
