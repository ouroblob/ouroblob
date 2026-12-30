use ouroblob_types::Uuid;

/// Why an operation on the cluster state failed.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No shelf is registered with the uuid.
    #[error("no shelf is registered as {uuid}")]
    UnknownShelf {
        /// The uuid.
        uuid: Uuid,
    },
    /// A record is damaged, or was written by a newer version.
    #[error("record {key}: {reason}")]
    Invalid {
        /// The key of the record.
        key: String,
        /// What is wrong with it.
        reason: String,
    },
    /// The store of the cluster state failed.
    #[error("the meta store failed: {0}")]
    Store(#[source] Box<dyn std::error::Error + Send + Sync>),
}
