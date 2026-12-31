use std::time::Duration;

use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Archives;
use crate::BucketChange;
use crate::BucketRecord;
use crate::Checks;
use crate::Chunk;
use crate::ChunkOwner;
use crate::Error;
use crate::Groups;
use crate::Guards;
use crate::Headers;
use crate::NewObject;
use crate::NewPart;
use crate::NewUpload;
use crate::ObjectRecord;
use crate::PartRecord;
use crate::PartRef;
use crate::Pieces;
use crate::Upload;
use crate::UploadRecord;
use crate::Values;

/// Whether a record may be read from what this process remembers.
///
/// What it remembers is never older than what it has returned or written before. What
/// others have written is seen a moment later, or up to 10 seconds later if the connection
/// to the store is lost. That something isn't there is never remembered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Read {
    /// It asks the store, so it sees every write that was done before, also by other
    /// processes. Whoever decides by it what to write or to delete needs this.
    Fresh,
    /// It returns what this process remembers, and asks the store if that is nothing.
    /// This is for all that is only shown to a user. Before the user is refused something
    /// because of it, it has to be read again.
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

/// A part of all records of some kind, for whoever goes through them.
#[derive(Debug)]
pub struct WalkPage<T> {
    /// Those that can be read.
    pub found: Vec<T>,
    /// Why others can't be read, which are left out.
    pub damaged: Vec<Error>,
    /// Where to go on, if there is more.
    pub next: Option<String>,
}

/// The buckets, objects and uploads.
///
/// A change is one write to one record, or several in an order that is safe to
/// stop at any point. After an error of the store, it may be done all the same. To
/// commit an object again is a new write then, which replaces whatever is there.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Catalog: Archives + Checks + Groups + Guards + Pieces + Values {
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

    /// Returns up to `limit` buckets with their names, from where the last page says. Unlike
    /// [`Self::bucket_list`], it goes on after a record that can't be read.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn bucket_walk(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(String, BucketRecord)>, Error>;

    /// Deletes a bucket without objects and uploads.
    ///
    /// Of this and a commit at the same moment, only one succeeds, so no object is
    /// lost that somebody was told is there. If the process of the commit stops right
    /// then, its object can stay without a bucket. It is in no list, and never gets into
    /// another bucket with this name.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, it isn't empty, or the store fails.
    async fn bucket_delete(&self, bucket: &str) -> Result<(), Error>;

    /// Replaces the settings of one kind of a bucket, and nothing else of it.
    ///
    /// If somebody else replaces the same settings or deletes the bucket at the same moment,
    /// this counts as done just before that.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, or the store fails.
    async fn bucket_configure(&self, bucket: &str, change: BucketChange) -> Result<(), Error>;

    /// Writes an object, and returns the one that it has replaced.
    ///
    /// Of several commits at once that can't all meet their conditions, only one
    /// does. Without a condition, one that is overtaken by another is written again, over
    /// that one. If it was there and is already replaced, it returns nothing.
    ///
    /// While the store fails, it tries again for a while, but never writes over
    /// anything that has come after its first try.
    ///
    /// # Errors
    ///
    /// When the condition isn't met, there is no such bucket, the name is not
    /// allowed, or the store fails. [`Error::Conflict`] when the object has changed
    /// since the condition was met. [`Error::Busy`] without a condition, when others were
    /// faster too often, or nobody can tell whether it was written and is gone already.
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
    /// doesn't tell whether the bucket is there. With an etag, there must be an object
    /// that has it.
    ///
    /// # Errors
    ///
    /// When the object has another etag, a name is not allowed, or the store fails.
    /// [`Error::Conflict`] when there is an etag, and somebody else has replaced or deleted
    /// the object at the same moment. [`Error::Busy`] without one, when others have replaced it
    /// too often.
    async fn object_delete(
        &self,
        bucket: &str,
        name: &str,
        etag: Option<&str>,
    ) -> Result<Option<ObjectRecord>, Error>;

    /// Replaces the tags of an object, and nothing else of it. Returns whether there is one.
    ///
    /// If somebody else replaces the object or its tags at the same moment, this counts as done
    /// just before that.
    ///
    /// # Errors
    ///
    /// When a name is not allowed, or the store fails. [`Error::Busy`] when somebody has
    /// deleted the object at the same moment.
    async fn object_tag(&self, bucket: &str, name: &str, tags: Headers) -> Result<bool, Error>;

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

    /// Starts an upload of an object in parts, and returns its id.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, the name is not allowed, or the store fails. When it has
    /// tags, and older versions can still be a part of the cluster, which don't know them.
    async fn upload_create(&self, bucket: &str, name: &str, upload: NewUpload) -> Result<Uuid, Error>;

    /// Returns an upload, if it is neither completed nor aborted. One that a process has
    /// begun to complete is still there until the object is.
    ///
    /// # Errors
    ///
    /// When a name is not allowed, or the store fails.
    async fn upload_get(&self, bucket: &str, name: &str, upload: Uuid)
    -> Result<Option<UploadRecord>, Error>;

    /// Returns up to `limit` uploads of the names that start with `prefix`, after
    /// the upload `start_after`: a name and an id, or only a name to leave out all
    /// uploads of it. The order is always the same, but where one name starts with
    /// another, it isn't that of the names.
    ///
    /// # Errors
    ///
    /// When a name is not allowed, or the store fails.
    async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<(&str, Option<Uuid>)>,
        limit: usize,
    ) -> Result<Vec<Upload>, Error>;

    /// Writes a part of an upload. It replaces the one with the same number, but an
    /// object that already has that one keeps it.
    ///
    /// While the store fails, it tries again for a while, but never writes over a part
    /// that has come after its first try.
    ///
    /// # Errors
    ///
    /// When there is no such upload, the number is not allowed, or the store fails.
    async fn part_commit(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        number: u32,
        part: NewPart,
    ) -> Result<(), Error>;

    /// Returns up to `limit` parts of an upload with their numbers, in order, after
    /// the number `start_after`.
    ///
    /// # Errors
    ///
    /// When there is no such upload, or the store fails.
    async fn part_list(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        start_after: u32,
        limit: usize,
    ) -> Result<Vec<(u32, PartRecord)>, Error>;

    /// Returns a part that an object refers to. It is gone once the object is.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn part_get(&self, upload: Uuid, part: &PartRef, read: Read) -> Result<Option<PartRecord>, Error>;

    /// Returns the parts with these numbers and etags, to complete an upload with them.
    /// Unlike [`Self::part_list`], it also works when the object was already made from
    /// these parts.
    ///
    /// # Errors
    ///
    /// When there is no such upload and no such object, a part isn't there or has
    /// another etag, or the store fails.
    async fn upload_parts(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        parts: &[(u32, String)],
    ) -> Result<Vec<PartRecord>, Error>;

    /// Makes an object from the parts with these numbers and etags, and returns the
    /// one that it has replaced, as [`Self::object_commit`] does. `etag` and
    /// `checksum` are those of the object. The upload is gone then, and so are its
    /// other parts.
    ///
    /// If the object was already made from the same parts of this upload, that is fine, and
    /// it returns nothing.
    ///
    /// # Errors
    ///
    /// When there is no such upload, a part isn't there or has another etag, they
    /// aren't in order, the condition isn't met, or the store fails. The upload
    /// stays as it is then, and can be completed again or aborted. [`Error::Conflict`] when the object has changed since the condition was
    /// met, and then the upload is gone. Also when it has changed since an earlier try that
    /// was interrupted: then the upload stays, and can be completed again. Without a condition,
    /// it is [`Error::Busy`] instead, and the upload always stays.
    #[allow(clippy::too_many_arguments, reason = "each of them is something else")]
    async fn upload_complete(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        parts: &[(u32, String)],
        etag: String,
        checksum: Option<String>,
        condition: Condition<'_>,
    ) -> Result<Option<ObjectRecord>, Error>;

    /// Ends an upload, and deletes its parts. One that is committed at the same
    /// moment can stay until [`Self::part_clean`]. If a process has begun to complete it,
    /// all parts stay until then, and if that process writes the object at the same
    /// moment, it is there all the same.
    ///
    /// # Errors
    ///
    /// When there is no such upload, its object was written, or the store fails.
    async fn upload_abort(&self, bucket: &str, name: &str, upload: Uuid) -> Result<(), Error>;

    /// Deletes the parts that belong to no upload and no object and are older than
    /// `min_age`, and returns how many. It also ends uploads that somebody has begun
    /// to complete so long ago. Processes that stop at the wrong moment leave them.
    /// It reads all parts there are.
    ///
    /// No commit may take as long as `min_age`: a day is a good choice.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn part_clean(&self, min_age: Duration) -> Result<usize, Error>;

    /// Deletes the objects and uploads of buckets that are gone, if they were written at
    /// least `min_age` ago, and returns how many. A
    /// process that stops while it writes something, just when the bucket is deleted, leaves
    /// them. Nobody was told that they exist, and nobody can find them.
    ///
    /// If an Oxia server that was replaced still answers, a new bucket can be missing in
    /// what it says. Nothing is lost then, as long as that takes less than `min_age`: a day
    /// is a good choice.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn bucket_clean(&self, min_age: Duration) -> Result<usize, Error>;

    /// Deletes an object that was made of parts of which none is there any more, if it is
    /// older than `min_age`, and returns whether it was one. A process that stops while two
    /// complete the same upload can leave it. Nobody was told that it exists, and it
    /// can't be read.
    ///
    /// # Errors
    ///
    /// When a name is not allowed, or the store fails.
    async fn object_drop_empty(&self, bucket: &str, name: &str, min_age: Duration) -> Result<bool, Error>;

    /// Deletes an object if a rule of its bucket says so: see [`BucketRecord::expiry`]. It
    /// looks at both again. `now_ms` is the time to go by, in milliseconds since 1970: whoever
    /// calls this must be sure that the clock is right. Returns whether it has deleted it.
    ///
    /// Whoever replaces it at the same moment may hear [`Error::Busy`], and then writes again.
    ///
    /// # Errors
    ///
    /// When a name is not allowed, or the store fails. It may be deleted all the same.
    async fn object_expire(&self, bucket: &str, name: &str, now_ms: u64) -> Result<bool, Error>;

    /// Like [`Self::object_expire`], for an upload, which it aborts.
    ///
    /// # Errors
    ///
    /// When a name is not allowed, or the store fails. It may be aborted all the same.
    async fn upload_expire(&self, bucket: &str, name: &str, upload: Uuid, now_ms: u64)
    -> Result<bool, Error>;

    /// Returns up to `limit` objects of the bucket with this id, from where the last page
    /// says. Unlike [`Self::object_list`], it goes on after a record that can't be read.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn object_walk(
        &self,
        bucket: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(String, ObjectRecord)>, Error>;

    /// Like [`Self::object_walk`], for the uploads that are neither completed nor aborted, or
    /// that may be, as their object can't be read.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn upload_walk(
        &self,
        bucket: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<Upload>, Error>;

    /// Like [`Self::object_walk`], for the last record of each part of an upload, with its
    /// number.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn part_walk(
        &self,
        upload: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(u32, PartRecord)>, Error>;

    /// Returns the chunks of up to `limit` parts, after the part `start_after`, with the
    /// upload and the number of each. These are all parts there are, whoever has them, also
    /// while an upload is completed, and with those that an object refers to although
    /// there is a newer one.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn part_chunks(
        &self,
        start_after: Option<(Uuid, u32)>,
        limit: usize,
    ) -> Result<Vec<(Uuid, u32, Vec<Chunk>)>, Error>;

    /// Returns the chunks of up to `limit` objects or parts, with their owners, from where the
    /// last page says. These are all chunks that any record lists: those of values,
    /// [`Self::part_chunks`], and those of objects that weren't uploaded in parts.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn chunk_walk(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(ChunkOwner, Vec<Chunk>)>, Error>;

    /// Tells whether an object or upload has a chunk with a copy at `offset`. An
    /// error doesn't mean that none has.
    ///
    /// A chunk is written before the record that lists it, so nothing has a new one
    /// yet. Whoever wants to delete it has to wait until it is old enough that no
    /// commit can still come.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn chunk_is_used(&self, owner: &ChunkOwner, offset: Offset) -> Result<bool, Error>;

    /// Returns the chunk that has a copy at `offset`, with all its copies, if the owner
    /// has one: see [`Self::chunk_is_used`].
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn chunk_find(&self, owner: &ChunkOwner, offset: Offset) -> Result<Option<Chunk>, Error>;

    /// Changes where the copies of a chunk are, from `old` to `new`. Returns whether
    /// the owner has a chunk with exactly the copies `new` now. If not, it has none
    /// with exactly the copies `old` any more, and nothing has changed.
    ///
    /// Others may remember the old copies for a while: see [`Read::Cached`].
    ///
    /// # Errors
    ///
    /// When the store fails. It may be changed all the same.
    /// [`Error::TooSlow`] without a change once `started`, from before the new copies were
    /// written, is `limit` ago: they may be deleted by then.
    async fn chunk_replace(
        &self,
        owner: &ChunkOwner,
        old: &[Offset],
        new: &[Offset],
        started: Stopwatch,
        limit: Duration,
    ) -> Result<bool, Error>;
}

#[cfg(test)]
#[path = "tests/catalog.rs"]
pub(crate) mod tests;
