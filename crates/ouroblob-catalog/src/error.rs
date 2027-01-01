use ouroblob_types::Uuid;

/// Why an operation on the catalog failed.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The name breaks the rules of S3 for buckets.
    #[error("{name:?} can't be the name of a bucket")]
    InvalidBucketName {
        /// The name.
        name: String,
    },
    /// The name of an object is empty or longer than 1024 bytes.
    #[error("the name of an object has 1 to 1024 bytes, not {length}")]
    InvalidObjectName {
        /// How many bytes it has.
        length: usize,
    },
    /// There is no such bucket.
    #[error("there is no bucket {bucket}")]
    NoSuchBucket {
        /// The bucket.
        bucket: String,
    },
    /// The bucket is there already.
    #[error("bucket {bucket} exists")]
    BucketExists {
        /// The bucket.
        bucket: String,
    },
    /// The bucket has objects, or uploads that are neither completed nor aborted.
    #[error("bucket {bucket} is not empty")]
    BucketNotEmpty {
        /// The bucket.
        bucket: String,
    },
    /// The object isn't as the condition wants it.
    #[error("the condition isn't met: the etag of the object is {found:?}")]
    ConditionFailed {
        /// The etag of the object that is there, if there is one.
        found: Option<String>,
    },
    /// Somebody else has written or deleted the object at the same moment. The write
    /// may have been done before that. Whoever tries again has to look at the object
    /// first.
    #[error("the object was changed at the same moment")]
    Conflict,
    /// Others have changed the object at the same moment, again and again, or in a way that
    /// leaves open whether this was done. Without a condition, doing it again is fine.
    #[error("others change the object all the time")]
    Busy,
    /// There is no such upload, or not any more.
    #[error("there is no upload {upload}")]
    NoSuchUpload {
        /// The upload.
        upload: Uuid,
    },
    /// The number of a part isn't from 1 to 10000.
    #[error("the number of a part is from 1 to 10000, not {number}")]
    InvalidPartNumber {
        /// The number.
        number: u32,
    },
    /// An upload can't be completed with a part that isn't there or has another
    /// etag.
    #[error("the upload has no part {number} with this etag")]
    InvalidPart {
        /// The number of the part.
        number: u32,
    },
    /// An upload can't be completed without parts, or with parts out of order.
    #[error("the parts must be in ascending order, and at least one")]
    InvalidPartOrder,
    /// It took too long until the catalog was told, mostly more than
    /// [`ouroblob_types::MAX_WRITE_TIME`], so the data may be deleted. Nothing has changed. An
    /// upload is still there, and can be completed again.
    #[error("it took too long to tell the catalog about new data")]
    TooSlow,
    /// An older version of the program may still run, which would read the record wrongly.
    #[error("the cluster can't do this before its upgrade is finished")]
    NotUpgraded,
    /// The key of a value is too long, together with its partition and the ids of its pieces.
    #[error(
        "a key with its partition must be shorter: all that is stored with a chunk has at most {most} bytes"
    )]
    KeyTooLong {
        /// The most bytes, with the ids that are stored as well.
        most: usize,
    },
    /// The store has lost some records, and nobody knows which. What nothing refers to may still be
    /// needed, so it isn't deleted.
    #[error(
        "Oxia has lost records ({lost} of {of} guards are gone), so nothing is deleted. Put back a backup \
         of it, or run `ouroblob accept-loss` to go on without them: see skills/backup"
    )]
    RecordsLost {
        /// How many guards are gone.
        lost: usize,
        /// How many there should be.
        of: usize,
    },
    /// The text isn't the owner of a chunk, or this can't be done with the chunks of such an owner.
    #[error("{0:?} is not the owner of a chunk")]
    InvalidOwner(String),
    /// Nobody can tell whether some data is needed, so it stays.
    #[error("nobody can tell whether this is needed: {0}")]
    Unclear(String),
    /// There is no such namespace here, which doesn't mean that nobody needs its data.
    #[error("nobody here knows the namespace {0}")]
    UnknownNamespace(Uuid),
    /// The store of the catalog failed.
    #[error(transparent)]
    Meta(#[from] ouroblob_meta::Error),
}
