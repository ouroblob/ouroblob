use std::time::Duration;

use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

use crate::VolumeKey;

/// Why something couldn't be done now. A later round tries it again.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The options would delete data that is about to be used.
    #[error("the minimum age of what is deleted must be at least {least:?}")]
    TooYoung {
        /// The least that is allowed.
        least: Duration,
    },
    /// The catalog failed.
    #[error(transparent)]
    Catalog(#[from] ouroblob_catalog::Error),
    /// The state of the cluster can't be read.
    #[error("can't find the nodes: {0}")]
    Cluster(#[source] ouroblob_meta::Error),
    /// A node can't be reached, or failed.
    #[error("a node failed: {0}")]
    Node(String),
    /// No node has the shelf.
    #[error("no node has the shelf of volume {0}")]
    Away(VolumeKey),
    /// A volume has something that can't be read.
    #[error("volume {volume} is damaged: {reason}")]
    Damaged {
        /// The volume.
        volume: VolumeKey,
        /// What is wrong with it.
        reason: String,
    },
    /// Nobody here knows what something in a volume is. A newer version may.
    #[error("volume {volume} has something unknown: {reason}")]
    Unknown {
        /// The volume.
        volume: VolumeKey,
        /// What it is.
        reason: String,
    },
    /// There is a good chunk, but not the one that the catalog lists.
    #[error("the chunk at {offset} is not the one that the catalog lists there")]
    OtherChunk {
        /// Where the chunk is.
        offset: Offset,
    },
    /// The catalog knows of no copy of a chunk.
    #[error("the chunk has no copy")]
    NoCopy,
    /// A volume can't be restored from the others of its group.
    #[error("can't restore a volume: {0}")]
    Group(#[from] ouroblob_group::Error),
    /// A chunk can't be put together from what is left of its group.
    #[error("too much is lost or damaged to restore the chunk at {offset}")]
    NotRestored {
        /// Where it was.
        offset: Offset,
    },
    /// A node has put a new copy where another one of the same chunk is.
    #[error("a new copy came to {offset}, where the chunk has one already")]
    SamePlace {
        /// Where it is.
        offset: Offset,
    },
    /// A node has put new data on a shelf that should become empty.
    #[error("shelf {shelf} gets no new data, as it should become empty")]
    Leaving {
        /// The shelf.
        shelf: ShelfId,
    },
    /// A namespace of keys may have lost some.
    #[error("not all is there that shows whether keys of users are lost, so nothing is deleted")]
    KeysLost,
    /// There is no node for one more copy.
    #[error("no other node has room")]
    NoRoom,
    /// The archive can't be used.
    #[error(transparent)]
    Archive(#[from] ouroblob_archive::Error),
    /// Somebody else has taken over the archive.
    #[error("somebody else has taken over the archive")]
    NotMine,
    /// There are too few nodes for a new group. The old one can still lose a volume, so it waits
    /// for another node.
    #[error("too few nodes with room for a new group, so the old one waits for another node")]
    Waits,
    /// The store had lost records for a while, so what was looked up since says nothing.
    #[error("Oxia had lost records for a while, so what is used must be looked up again")]
    LostMeanwhile,
    /// It took too long to tell the catalog about new data, which may be deleted soon.
    #[error("it took too long to write new data")]
    TooSlow,
}

impl Error {
    /// Says that the bytes of a volume can't be understood. What a newer version has written isn't
    /// damaged: it must stay as it is, and so must the records that list it.
    pub(crate) fn of_bytes(volume: VolumeKey, error: &ouroblob_shelf::Error) -> Self {
        let reason = error.to_string();
        match error {
            ouroblob_shelf::Error::Newer { .. } => Self::Unknown { volume, reason },
            _ => Self::Damaged { volume, reason },
        }
    }

    /// Whether another node may do it better.
    pub(crate) fn is_of_node(&self) -> bool {
        matches!(self, Self::Damaged { .. } | Self::Node(_) | Self::Leaving { .. })
    }
}
