use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
#[cfg(compio_sim)]
use std::sync::atomic::AtomicU64;
#[cfg(compio_sim)]
use std::sync::atomic::Ordering;

use ouroblob_types::VolumeId;

use crate::directory::Directory;
use crate::error::Error;
use crate::space::Space;

/// The name of the file that is locked.
#[cfg(not(compio_sim))]
pub(crate) const LOCK: &str = "lock";

/// The size of a simulated disk.
#[cfg(compio_sim)]
const SIMULATED_BYTES: u64 = 1 << 40;

/// Keeps other processes out of a shelf. The system releases it when the
/// process ends. A simulation has a single process, and no lock.
#[derive(Debug)]
pub(crate) struct Lock {
    /// It also leads to the file system of the shelf.
    #[cfg(not(compio_sim))]
    file: std::fs::File,
    /// What a simulated disk says about its space.
    #[cfg(compio_sim)]
    free: AtomicU64,
    /// The volumes that somebody writes to, on any thread.
    written: Mutex<HashSet<VolumeId>>,
    /// Those that this process has written to, and that have no end.
    unclosed: Mutex<HashSet<VolumeId>>,
}

/// The most that all volumes of a shelf together may have in the memory of the system, and
/// not on the disk, but each may always have one chunk. A slow disk takes about 2 seconds
/// for it.
const MAX_UNSYNCED: u64 = 256 << 20;

/// Keeps a shelf locked, and says that a volume is written to, until it is dropped.
#[derive(Debug)]
pub(crate) struct Writing {
    lock: Arc<Lock>,
    volume: VolumeId,
}

impl Writing {
    pub(crate) fn new(lock: Arc<Lock>, volume: VolumeId) -> Self {
        lock.written().insert(volume);
        lock.unclosed().insert(volume);
        Self { lock, volume }
    }

    /// Returns how much of the volume may be in memory only, as all that are written to share
    /// what the shelf may have.
    pub(crate) fn max_unsynced(&self) -> u64 {
        MAX_UNSYNCED / self.lock.written().len().max(1) as u64
    }

    /// Notes that the volume has an end, which is on disk.
    pub(crate) fn closed(&self) {
        self.lock.unclosed().remove(&self.volume);
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        self.lock.written().remove(&self.volume);
    }
}

impl Lock {
    fn written(&self) -> MutexGuard<'_, HashSet<VolumeId>> {
        // Every change is a single one, so a panic elsewhere leaves nothing half done
        self.written.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The volumes that this process has written to, and that have no end.
    pub(crate) fn unclosed(&self) -> MutexGuard<'_, HashSet<VolumeId>> {
        self.unclosed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether somebody writes to a volume.
    pub(crate) fn is_written(&self, volume: VolumeId) -> bool {
        self.written().contains(&volume)
    }

    #[cfg(not(compio_sim))]
    pub(crate) async fn take(dir: &Directory) -> Result<Self, Error> {
        use std::fs::TryLockError;
        use std::os::fd::AsFd;

        use compio::fs::OpenOptions;

        let file = dir.open_file(LOCK, OpenOptions::new().write(true).create(true)).await?;
        let locked = || {
            // The same open file, which stays locked until this one is closed
            let file = std::fs::File::from(file.as_fd().try_clone_to_owned().map_err(TryLockError::Error)?);
            // The kernel keeps locks in memory, and this one doesn't wait for another process
            file.try_lock().map(|()| Self { file, written: Mutex::default(), unclosed: Mutex::default() })
        };
        locked().map_err(|error: TryLockError| match error {
            TryLockError::WouldBlock => Error::Locked { dir: dir.path().into() },
            TryLockError::Error(error) => Error::io(dir.path_of(LOCK))(error),
        })
    }

    #[cfg(compio_sim)]
    pub(crate) async fn take(_dir: &Directory) -> Result<Self, Error> {
        Ok(Self {
            free: AtomicU64::new(SIMULATED_BYTES),
            written: Mutex::default(),
            unclosed: Mutex::default(),
        })
    }

    #[cfg(not(compio_sim))]
    pub(crate) fn space(&self) -> io::Result<Space> {
        Space::of(&self.file)
    }

    #[cfg(compio_sim)]
    pub(crate) fn space(&self) -> io::Result<Space> {
        Ok(Space { total: SIMULATED_BYTES, free: self.free.load(Ordering::Relaxed) })
    }

    #[cfg(compio_sim)]
    pub(crate) fn set_free_bytes(&self, bytes: u64) {
        self.free.store(bytes, Ordering::Relaxed);
    }
}
