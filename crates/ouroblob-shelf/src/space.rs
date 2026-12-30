/// The space of a file system, in bytes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Space {
    /// Its size, which doesn't change with its use.
    pub(crate) total: u64,
    /// What is left for a normal user, without what it keeps for root.
    pub(crate) free: u64,
}

#[cfg(not(compio_sim))]
impl Space {
    /// The space of the file system of an open file. The kernel has it in
    /// memory, so this doesn't wait for the disk.
    pub(crate) fn of(file: impl std::os::fd::AsFd) -> std::io::Result<Self> {
        Ok(rustix::fs::fstatvfs(file)?.into())
    }
}

#[cfg(not(compio_sim))]
impl From<rustix::fs::StatVfs> for Space {
    fn from(stat: rustix::fs::StatVfs) -> Self {
        let bytes = |blocks: u64| blocks.saturating_mul(stat.f_frsize);
        Self { total: bytes(stat.f_blocks), free: bytes(stat.f_bavail) }
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/space.rs"]
mod tests;
