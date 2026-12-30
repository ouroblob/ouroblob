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
}

/// Keeps a shelf locked, and says that a volume is written to, until it is dropped.
#[derive(Debug)]
pub(crate) struct Writing {
    lock: Arc<Lock>,
    volume: VolumeId,
}

impl Writing {
    pub(crate) fn new(lock: Arc<Lock>, volume: VolumeId) -> Self {
        lock.written().insert(volume);
        Self { lock, volume }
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

    /// Whether somebody writes to a volume.
    pub(crate) fn is_written(&self, volume: VolumeId) -> bool {
        self.written().contains(&volume)
    }

    #[cfg(not(compio_sim))]
    pub(crate) async fn take(dir: &Directory) -> Result<Self, Error> {
        use std::fs::TryLockError;

        use rustix::fs::Mode;
        use rustix::fs::OFlags;

        let path = dir.path_of(LOCK);
        let fd = dir.descriptor().map_err(Error::io(&path))?;
        // A disk that hangs must not hold up the thread
        let locked = crate::blocking::run(move || {
            let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::CLOEXEC;
            let file = rustix::fs::openat(fd, LOCK, flags, Mode::from_raw_mode(0o666));
            let file = std::fs::File::from(file.map_err(|error| TryLockError::Error(error.into()))?);
            file.try_lock().map(|()| Self { file, written: Mutex::default() })
        });
        locked.await.map_err(|error: TryLockError| match error {
            TryLockError::WouldBlock => Error::Locked { dir: dir.path().into() },
            TryLockError::Error(error) => Error::io(path)(error),
        })
    }

    #[cfg(compio_sim)]
    pub(crate) async fn take(_dir: &Directory) -> Result<Self, Error> {
        Ok(Self { free: AtomicU64::new(SIMULATED_BYTES), written: Mutex::default() })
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
