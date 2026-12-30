use std::io;
#[cfg(compio_sim)]
use std::sync::atomic::AtomicU64;
#[cfg(compio_sim)]
use std::sync::atomic::Ordering;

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
}

impl Lock {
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
            file.try_lock().map(|()| Self { file })
        });
        locked.await.map_err(|error: TryLockError| match error {
            TryLockError::WouldBlock => Error::Locked { dir: dir.path().into() },
            TryLockError::Error(error) => Error::io(path)(error),
        })
    }

    #[cfg(compio_sim)]
    pub(crate) async fn take(_dir: &Directory) -> Result<Self, Error> {
        Ok(Self { free: AtomicU64::new(SIMULATED_BYTES) })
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
