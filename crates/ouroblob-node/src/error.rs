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
    /// The directory of the shelf isn't there any more.
    #[error("{} is gone", dir.display())]
    Gone {
        /// The directory of the shelf.
        dir: PathBuf,
    },
    /// Nothing is mounted at the directory, so it is on another disk than people think.
    #[error("{} is not a mount point. Is its disk mounted?", dir.display())]
    NotMounted {
        /// The directory of the shelf.
        dir: PathBuf,
    },
    /// The disk of a shelf that was in use is not at its directory any more, but
    /// another one, which nothing may be written to.
    #[error("the disk of shelf {shelf} is not at {} any more, but another one", dir.display())]
    OtherDisk {
        /// The shelf.
        shelf: ShelfId,
        /// Its directory.
        dir: PathBuf,
    },
    /// The kernel doesn't tell what is a mount point.
    #[error("can't tell if {} is a mount point, which takes Linux 5.8 or later", dir.display())]
    UnknownMount {
        /// The directory of the shelf.
        dir: PathBuf,
    },
    /// Two shelves of the node have the same UUID.
    #[error("{} is on the same file system as {}, or a copy of it", dir.display(), other.display())]
    SameDisk {
        /// The shelf that is refused.
        dir: PathBuf,
        /// The one that has it.
        other: PathBuf,
    },
    /// The cluster doesn't know the disk, and its config says not to register
    /// one just because a node has it.
    #[error("the disk of {} is not registered: {uuid}", dir.display())]
    NotRegistered {
        /// The directory of the shelf.
        dir: PathBuf,
        /// The UUID of its file system.
        uuid: Uuid,
    },
    /// The cluster gave the id of a shelf that the node uses to another disk as well, as
    /// when it has lost its data.
    #[error("{} can't be shelf {shelf}, as another disk is. Has the cluster lost its data?", dir.display())]
    SameShelf {
        /// The shelf.
        shelf: ShelfId,
        /// The directory of the disk that is refused.
        dir: PathBuf,
    },
    /// The disk has a shelf that isn't registered. If the cluster gave its id out again,
    /// the data of two shelves would get mixed up.
    #[error(
        "the cluster doesn't know shelf {shelf} of {}. It is from another cluster, or this one has lost its data",
        dir.display()
    )]
    UnknownShelf {
        /// The shelf, as its disk says.
        shelf: ShelfId,
        /// Its directory.
        dir: PathBuf,
    },
    /// The cluster has a record of the disk that isn't the one that the node has used it with,
    /// as after an old backup of its data was restored.
    #[error("the cluster has another record of shelf {shelf} of {} now. Was an old backup restored?", dir.display())]
    OtherRecord {
        /// The shelf, as its disk says.
        shelf: ShelfId,
        /// Its directory.
        dir: PathBuf,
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
