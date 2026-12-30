use std::io;
use std::path::Path;

#[cfg(not(compio_sim))]
use crate::blocking;

/// The space of a file system, in bytes, without what it keeps for root.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Space {
    pub(crate) total: u64,
    pub(crate) free: u64,
}

impl Space {
    /// The space of the file system of `dir`.
    #[cfg(not(compio_sim))]
    pub(crate) async fn of(dir: &Path) -> io::Result<Self> {
        let dir = dir.to_path_buf();
        blocking::run(move || Self::read(&dir)).await
    }

    /// The disk of a simulation has no size to ask for: it's always an empty
    /// one of 1 TiB.
    #[cfg(compio_sim)]
    pub(crate) async fn of(_dir: &Path) -> io::Result<Self> {
        Ok(Self { total: 1 << 40, free: 1 << 40 })
    }

    /// Like [`Space::of`], but blocks the thread.
    #[cfg(not(compio_sim))]
    pub(crate) fn read(dir: &Path) -> io::Result<Self> {
        let stat = rustix::fs::statvfs(dir)?;
        let reserved = stat.f_bfree.saturating_sub(stat.f_bavail);
        let bytes = |blocks: u64| blocks.saturating_mul(stat.f_frsize);
        Ok(Self { total: bytes(stat.f_blocks.saturating_sub(reserved)), free: bytes(stat.f_bavail) })
    }
}
