use grpc_compio::Status;

/// Why something can't be done with the objects.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The catalog refuses it, or failed. A failure of its store leaves open whether
    /// a change was made.
    #[error(transparent)]
    Catalog(#[from] ouroblob_catalog::Error),
    /// The state of the cluster can't be read.
    #[error("can't find the nodes: {0}")]
    Cluster(#[from] ouroblob_meta::Error),
    /// There is no such object.
    #[error("there is no object {name:?} in bucket {bucket}")]
    NoSuchObject {
        /// The bucket, which is there.
        bucket: String,
        /// The name.
        name: String,
    },
    /// The object has none of the bytes that were asked for.
    #[error("the range is outside the object, which has {size} bytes")]
    OutsideRange {
        /// How many bytes the object has.
        size: u64,
    },
    /// The bucket is a new one: the one that the data was written for was deleted. Writing
    /// the object again from the start works.
    #[error("bucket {bucket} was deleted and created again")]
    BucketReplaced {
        /// The bucket.
        bucket: String,
    },
    /// Too few nodes have confirmed a chunk.
    #[error("only {confirmed} nodes have stored a chunk, but {needed} must")]
    NotStored {
        /// How many have.
        confirmed: usize,
        /// How many it takes.
        needed: usize,
        /// What the last node that failed has said, if there was one.
        #[source]
        reason: Option<Status>,
    },
    /// The nodes have too much to write already. It may work later.
    #[error("the nodes have too much to write")]
    Busy,
    /// Too few nodes have room for a chunk. It works again once space is freed, or there are more
    /// disks.
    #[error("the disks are full: too few nodes have room for a chunk")]
    Full,
    /// No copy of a chunk can be read now. It may work later.
    #[error("no copy of a chunk can be read")]
    Unreadable {
        /// What the last node that failed has said, if there was one.
        #[source]
        reason: Option<Status>,
    },
    /// The archive that has a chunk can't be read now, or has no key here.
    #[error(transparent)]
    Archive(#[from] ouroblob_archive::Error),
    /// The object was replaced or deleted while it was read, and its data is gone.
    #[error("the object is gone")]
    Gone,
    /// Writing the object or the part took so long that its first data may be gone.
    #[error("it took longer than 12 hours to write it")]
    TooSlow,
    /// An earlier call has failed, or was dropped before it was done.
    #[error("an earlier call was not done")]
    Broken,
}
