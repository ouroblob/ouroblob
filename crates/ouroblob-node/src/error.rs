use std::path::PathBuf;

use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

/// Why a node, or one of its shelves, can't be used.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The cluster state can't be read or written, or says no.
    #[error(transparent)]
    Meta(#[from] ouroblob_meta::Error),
    /// The shelf can't be opened.
    #[error(transparent)]
    Shelf(#[from] ouroblob_shelf::Error),
    /// The node hasn't opened it yet, or has stopped.
    #[error("{} is not open", dir.display())]
    NotOpen {
        /// The directory of the shelf.
        dir: PathBuf,
    },
    /// Two shelves of the node are on the same file system.
    #[error("{} is on the same file system as {}", dir.display(), other.display())]
    SameDisk {
        /// The shelf that is refused.
        dir: PathBuf,
        /// The one that comes first in the options.
        other: PathBuf,
    },
    /// The cluster doesn't know the disk, and its settings say not to register
    /// one just because a node has it.
    #[error("the disk of {} is not registered: {uuid}", dir.display())]
    NotRegistered {
        /// The directory of the shelf.
        dir: PathBuf,
        /// The UUID of its file system.
        uuid: Uuid,
    },
    /// The shelf was registered with another kind of disk.
    #[error("shelf {shelf} is registered as {registered}, not {configured}")]
    WrongDisk {
        /// The shelf.
        shelf: ShelfId,
        /// What the cluster knows.
        registered: Disk,
        /// What the options say.
        configured: Disk,
    },
    /// The shelf was removed from the cluster.
    #[error("shelf {shelf} was removed from the cluster")]
    Removed {
        /// The shelf.
        shelf: ShelfId,
    },
    /// The cluster state didn't answer when the node stopped.
    #[error("the cluster state doesn't answer, and keeps the claims until they time out")]
    ClaimsStay,
    /// The disk of the shelf hangs, or is very slow.
    #[error("the disk of shelf {shelf} doesn't answer")]
    NoAnswer {
        /// The shelf.
        shelf: ShelfId,
    },
    /// No shelf can take a new volume.
    #[error("no {disk} takes new data")]
    NoShelf {
        /// The kind of disk that was asked for.
        disk: Disk,
    },
    /// The shelf has volumes, but the cluster has just met it.
    #[error("{} has the volumes of another cluster", dir.display())]
    Foreign {
        /// The directory of the shelf.
        dir: PathBuf,
    },
}
