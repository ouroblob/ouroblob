/// The space of a file system, in bytes, without what it keeps for root.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Space {
    pub(crate) total: u64,
    pub(crate) free: u64,
}

#[cfg(not(compio_sim))]
impl Space {
    /// The space of the file system of an open file. The kernel has it in
    /// memory, so this doesn't wait for the disk.
    pub(crate) fn of(file: &std::fs::File) -> std::io::Result<Self> {
        let stat = rustix::fs::fstatvfs(file)?;
        let reserved = stat.f_bfree.saturating_sub(stat.f_bavail);
        let bytes = |blocks: u64| blocks.saturating_mul(stat.f_frsize);
        Ok(Self { total: bytes(stat.f_blocks.saturating_sub(reserved)), free: bytes(stat.f_bavail) })
    }
}
