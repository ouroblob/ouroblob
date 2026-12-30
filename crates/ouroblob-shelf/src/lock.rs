use std::io;
use std::path::Path;
#[cfg(compio_sim)]
use std::sync::atomic::AtomicU64;
#[cfg(compio_sim)]
use std::sync::atomic::Ordering;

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
    pub(crate) async fn take(dir: &Path) -> Result<Self, Error> {
        let dir = dir.to_path_buf();
        // A disk that hangs must not hold up the thread
        crate::blocking::run(move || {
            let path = dir.join(LOCK);
            let file = std::fs::File::create(&path).map_err(Error::io(&path))?;
            match file.try_lock() {
                Ok(()) => Ok(Self { file }),
                Err(std::fs::TryLockError::WouldBlock) => Err(Error::Locked { dir }),
                Err(std::fs::TryLockError::Error(error)) => Err(Error::io(&path)(error)),
            }
        })
        .await
    }

    #[cfg(compio_sim)]
    pub(crate) async fn take(_dir: &Path) -> Result<Self, Error> {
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
