use crate::BucketRecord;
use crate::Error;
use crate::NewObject;
use crate::ObjectRecord;

/// How new a record has to be that is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Read {
    /// It asks the store, so it sees every write that was done before, also by
    /// other processes. This is what S3 promises.
    Fresh,
    /// It may take what this process remembers. It sees every write that was done
    /// before by this process, but those of others only a moment later, or up to 10
    /// seconds later while the connection to the store is lost.
    Cached,
}

/// What an object must be like for a commit to replace it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition<'a> {
    /// Anything, or not there.
    None,
    /// Not there.
    IfNotExists,
    /// There, with this etag.
    IfMatch(&'a str),
}

/// A part of the objects in a bucket, in the order of the bytes of their names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectPage {
    /// The objects with their names, without those in a common prefix.
    pub objects: Vec<(String, ObjectRecord)>,
    /// The common prefixes, each up to and with the delimiter.
    pub prefixes: Vec<String>,
    /// Where to go on: the `start_after` of the next page, if there is more.
    pub next: Option<String>,
}

/// The buckets, objects and uploads.
///
/// A change is one write to one record, or several in an order that is safe to
/// stop at any point. Trying again after an error is safe, but the first try may
/// have done it all the same.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Catalog {
    /// Creates a bucket. Its number of replicas is what the config of the cluster
    /// says now.
    ///
    /// # Errors
    ///
    /// When it exists, the name is not allowed, or the store fails.
    async fn bucket_create(&self, bucket: &str) -> Result<BucketRecord, Error>;

    /// Returns a bucket, if there is one with this name.
    ///
    /// # Errors
    ///
    /// When the name is not allowed, or the store fails.
    async fn bucket_get(&self, bucket: &str, read: Read) -> Result<Option<BucketRecord>, Error>;

    /// Returns all buckets with their names, in the order of the names.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn bucket_list(&self) -> Result<Vec<(String, BucketRecord)>, Error>;

    /// Deletes a bucket without objects and uploads.
    ///
    /// Of this and a commit at the same moment, only one succeeds, so no object is
    /// lost that somebody was told is there. If the process of the commit stops
    /// right then, its object can stay without a bucket. Nobody was told that it is
    /// there, but it shows up if the bucket is created again.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, it isn't empty, or the store fails.
    async fn bucket_delete(&self, bucket: &str) -> Result<(), Error>;

    /// Writes an object, and returns the one that it has replaced.
    ///
    /// Of several commits at once that can't all meet their conditions, only one
    /// does. Without a condition, one that is overtaken by another counts as done
    /// just before that one, and returns nothing.
    ///
    /// # Errors
    ///
    /// When the condition isn't met, there is no such bucket, the name is not
    /// allowed, or the store fails.
    async fn object_commit(
        &self,
        bucket: &str,
        name: &str,
        object: NewObject,
        condition: Condition<'_>,
    ) -> Result<Option<ObjectRecord>, Error>;

    /// Returns an object, if there is one with this name. It doesn't tell whether
    /// the bucket is there.
    ///
    /// # Errors
    ///
    /// When a name is not allowed, or the store fails.
    async fn object_get(&self, bucket: &str, name: &str, read: Read) -> Result<Option<ObjectRecord>, Error>;

    /// Deletes an object, and returns it. If there is none, that is fine. It
    /// doesn't tell whether the bucket is there.
    ///
    /// # Errors
    ///
    /// When a name is not allowed, or the store fails.
    async fn object_delete(&self, bucket: &str, name: &str) -> Result<Option<ObjectRecord>, Error>;

    /// Returns up to `limit` objects and common prefixes, of the objects whose
    /// names start with `prefix` and come after `start_after`.
    ///
    /// Names that have the delimiter after `prefix` are not listed: what they have
    /// in common up to the delimiter is, once. An empty delimiter is none. If
    /// `start_after` is itself such a common prefix, everything in it is left out.
    ///
    /// It always asks the store. Of the changes that are made meanwhile, it may see
    /// some and not others.
    ///
    /// # Errors
    ///
    /// When the name of the bucket is not allowed, or the store fails.
    async fn object_list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: &str,
        start_after: &str,
        limit: usize,
    ) -> Result<ObjectPage, Error>;
}
