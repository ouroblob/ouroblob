use std::error::Error as StdError;

use ouroblob_catalog::Error as CatalogError;
use ouroblob_meta::Error as MetaError;

use crate::Sequence;
use crate::Version;
use crate::objects;

/// What comes back, or why it doesn't.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why something can't be done.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The condition isn't met. Nothing has changed.
    #[error("another version is there: {found:?}")]
    Conflict {
        /// What is there, if there is something.
        found: Option<Version>,
    },
    /// There is no such key.
    #[error("there is no such key")]
    NotFound,
    /// The stream with the value has failed. Nothing has changed.
    #[error("the value can't be read: {0}")]
    Input(#[source] Box<dyn StdError>),
    /// It doesn't work now, but may later. Nothing has changed.
    #[error("it doesn't work now: {0}")]
    Unavailable(String),
    /// Nobody knows whether it was done.
    #[error("it may be done or not: {0}")]
    Unknown(String),
    /// The version that was being read was replaced or deleted too long ago.
    #[error("the version that was being read is gone")]
    Gone,
    /// The journal begins later: what is before that was trimmed.
    #[error("the journal begins at {first} now")]
    Trimmed {
        /// Its first record.
        first: Sequence,
    },
    /// The journal ends before the number to read from. Its keys were deleted, and its numbers begin
    /// at 1 again, or there has never been such a number.
    #[error("the journal was deleted, or has never been so long")]
    Restarted,
    /// The data of some records of a journal is lost.
    #[error("the data of some records is lost, and the next ones begin at {next}")]
    Lost {
        /// Where to go on.
        next: Sequence,
    },
    /// The value is longer than this.
    #[error("the value has more than {limit} bytes")]
    TooLarge {
        /// The most bytes.
        limit: u64,
    },
    /// It can't be done like this, whatever is stored.
    #[error("{0}")]
    Invalid(String),
    /// This cluster or namespace can't do it.
    #[error("{0}")]
    NotSupported(&'static str),
    /// Somebody else has written the record, or a newer version of ouroblob, or it is damaged.
    #[error("{0}")]
    Unreadable(String),
}

impl From<MetaError> for Error {
    /// For calls that change nothing. After others, nobody knows.
    fn from(error: MetaError) -> Self {
        match error {
            MetaError::Invalid { .. } | MetaError::TooOld { .. } => Self::Unreadable(error.to_string()),
            MetaError::NamespaceLost { .. } => Self::Unreadable(error.to_string()),
            MetaError::NamespaceTaken { .. }
            | MetaError::NoNamespace { .. }
            | MetaError::NoCluster { .. } => Self::Invalid(error.to_string()),
            MetaError::NotUpgraded { .. } => Self::NotSupported(
                "it needs `ouroblob finish-upgrade`, once nothing older than 0.3.0 runs any more",
            ),
            _ => Self::Unavailable(error.to_string()),
        }
    }
}

impl From<CatalogError> for Error {
    fn from(error: CatalogError) -> Self {
        match error {
            CatalogError::Meta(error) => error.into(),
            CatalogError::KeyTooLong { .. } => Self::Invalid(error.to_string()),
            CatalogError::NotUpgraded => Self::NotSupported("the upgrade of the cluster isn't finished"),
            _ => Self::Unavailable(error.to_string()),
        }
    }
}

impl From<objects::Error> for Error {
    /// For the data, which nobody sees before its key is written.
    fn from(error: objects::Error) -> Self {
        match error {
            objects::Error::Catalog(error) => error.into(),
            objects::Error::Cluster(error) => error.into(),
            objects::Error::Gone => Self::Gone,
            _ => {
                // What the node has said helps to find out why
                let reason = error.source().map(|reason| format!(": {reason}"));
                Self::Unavailable(format!("{error}{}", reason.unwrap_or_default()))
            }
        }
    }
}
