use std::io;
use std::path::PathBuf;

use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::format::NEWER;

/// Why an operation on a shelf failed.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The file system failed.
    #[error("{}: {source}", path.display())]
    Io {
        /// The file or directory of the operation.
        path: PathBuf,
        /// The error of the file system.
        source: io::Error,
    },
    /// The directory has something, but isn't a shelf. It may be the wrong
    /// directory, or a shelf that lost its `shelf.meta`.
    #[error("{} is not a shelf: it has {found} but no shelf.meta", dir.display())]
    NotAShelf {
        /// The directory.
        dir: PathBuf,
        /// What it has.
        found: String,
    },
    /// The directory has no shelf, but one with data should be there.
    #[error("shelf {id} is missing: there is none in {}", dir.display())]
    Missing {
        /// The directory.
        dir: PathBuf,
        /// The shelf that should be there.
        id: ShelfId,
    },
    /// Another process has the shelf open.
    #[error("{} is open in another process", dir.display())]
    Locked {
        /// The directory of the shelf.
        dir: PathBuf,
    },
    /// The shelf exists with other options, as when two disks are swapped.
    #[error("{} is shelf {found}, not {expected}", dir.display())]
    Mismatch {
        /// The directory of the shelf.
        dir: PathBuf,
        /// What the options say.
        expected: String,
        /// What `shelf.meta` says.
        found: String,
    },
    /// A file is damaged, or was written by a newer version.
    #[error("{}: {reason}", path.display())]
    Invalid {
        /// The file.
        path: PathBuf,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// The shelf has no such volume.
    #[error("{} has no volume {id}", dir.display())]
    NoVolume {
        /// The directory of the shelf.
        dir: PathBuf,
        /// The volume.
        id: VolumeId,
    },
    /// The volume may still be written to.
    #[error("volume {id} of {} is not closed", dir.display())]
    NotClosed {
        /// The directory of the shelf.
        dir: PathBuf,
        /// The volume.
        id: VolumeId,
    },
    /// The file system has no UUID, as in memory or on the network.
    #[error("{}: can't find the UUID of its file system: {source}", dir.display())]
    NoUuid {
        /// A directory on the file system.
        dir: PathBuf,
        /// Whether something is mounted exactly there, if the kernel can tell.
        mount_point: Option<bool>,
        /// What the kernel answered.
        source: io::Error,
    },
    /// Whether the directory is on an SSD or a hard disk can't be found.
    #[error("{}: can't tell if it is on an SSD or a hard disk: {source}", dir.display())]
    UnknownDisk {
        /// The directory.
        dir: PathBuf,
        /// What went wrong.
        source: io::Error,
    },
    /// No chunk starts at the offset. Either the offset is wrong, or the file
    /// lost what was there.
    #[error("no chunk at {offset}")]
    NoChunk {
        /// Where a chunk should start.
        offset: Offset,
    },
    /// A good chunk starts at the offset, but it is not the one that was asked for. The
    /// disk is a copy, or was put back to an older state.
    #[error("the chunk at {offset} is another one")]
    OtherChunk {
        /// Where the chunk starts.
        offset: Offset,
    },
    /// The chunk is damaged, so it can't be read.
    #[error("the chunk at {offset} is damaged: {reason}")]
    Damaged {
        /// Where the chunk starts.
        offset: Offset,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// A newer version of the program has written it in a way that nobody knows here. That is
    /// no damage.
    #[error("what is at {offset} was written by a newer version")]
    Newer {
        /// Where it starts.
        offset: Offset,
    },
    /// The caller passed something wrong.
    #[error("wrong argument: {reason}")]
    InvalidArgument {
        /// What is wrong with it.
        reason: &'static str,
    },
    /// The volume takes no more writes. Another one still may.
    #[error("{} takes no more writes: {reason}", path.display())]
    NotWritable {
        /// The file of the volume.
        path: PathBuf,
        /// Why it takes none.
        reason: &'static str,
    },
}

impl Error {
    /// Says that something can't be read, for a reason that whoever has decoded it gives.
    pub(crate) fn unreadable(offset: Offset, reason: &'static str) -> Self {
        if reason == NEWER { Self::Newer { offset } } else { Self::Damaged { offset, reason } }
    }

    pub(crate) fn io(path: impl Into<PathBuf>) -> impl FnOnce(io::Error) -> Self {
        move |source| Self::Io { path: path.into(), source }
    }

    /// Whether a file or directory isn't there.
    pub(crate) fn is_not_found(&self) -> bool {
        matches!(self, Self::Io { source, .. } if source.kind() == io::ErrorKind::NotFound)
    }
}
