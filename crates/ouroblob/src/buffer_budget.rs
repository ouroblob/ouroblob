use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;

/// The least that a default budget has.
const MIN_DEFAULT: u64 = 64 << 20;
/// What part of a budget last copies may keep that nobody waits for any more.
const LATE_SHARE: u64 = 4;

/// How much data all readers and writers together may keep in memory: what is read
/// ahead, and what is not stored yet.
///
/// Clones are the same budget, also for the clients of other threads. Nobody ever waits
/// for it. While it is used up, each reader and each writer only has about 1 MiB at a
/// time, which makes it slow, and this little is always allowed.
#[derive(Clone, Debug)]
pub struct BufferBudget(Arc<Budget>);

#[derive(Debug)]
struct Budget {
    limit: u64,
    used: AtomicU64,
    /// How much of it belongs to objects that are stored and answered, and only wait for their
    /// last copies.
    late: Option<BufferBudget>,
}

impl BufferBudget {
    /// Makes a budget of so many bytes.
    pub fn new(limit: u64) -> Self {
        let new = |limit, late| Self(Arc::new(Budget { limit, used: AtomicU64::new(0), late }));
        new(limit, Some(new(limit / LATE_SHARE, None)))
    }

    /// Takes so many bytes of the part for the last copies of what is answered already, unless
    /// that is more than what is left. They still count in the whole budget, too.
    pub(crate) fn try_take_late(&self, bytes: u64) -> Option<Buffers> {
        self.0.late.as_ref()?.try_take(bytes)
    }

    /// Returns how many bytes it has.
    pub fn limit(&self) -> u64 {
        self.0.limit
    }

    /// Returns how many bytes are used now. It can be a little more than the limit.
    pub fn used(&self) -> u64 {
        self.0.used.load(Relaxed)
    }

    /// Takes so many bytes, unless that is more than what is left.
    pub(crate) fn try_take(&self, bytes: u64) -> Option<Buffers> {
        let mut buffers = Buffers { budget: self.clone(), bytes: 0 };
        buffers.try_grow(bytes).then_some(buffers)
    }

    /// Takes so many bytes in any case.
    pub(crate) fn take(&self, bytes: u64) -> Buffers {
        self.0.used.fetch_add(bytes, Relaxed);
        Buffers { budget: self.clone(), bytes }
    }
}

/// A quarter of the memory that this process may use.
impl Default for BufferBudget {
    fn default() -> Self {
        Self::new((memory() / 4).max(MIN_DEFAULT))
    }
}

/// Some bytes of a budget, until this is dropped.
#[derive(Debug)]
pub(crate) struct Buffers {
    budget: BufferBudget,
    bytes: u64,
}

impl Buffers {
    /// Takes so many bytes more, unless that is more than what is left. Returns whether
    /// it has.
    pub(crate) fn try_grow(&mut self, bytes: u64) -> bool {
        let Budget { limit, used, .. } = &*self.budget.0;
        let grown = |used: u64| used.checked_add(bytes).filter(|used| used <= limit);
        let is_done = used.try_update(Relaxed, Relaxed, grown).is_ok();
        self.bytes += if is_done { bytes } else { 0 };
        is_done
    }

    /// Returns how many bytes it has.
    pub(crate) fn len(&self) -> usize {
        usize::try_from(self.bytes).expect("nobody takes so many")
    }

    /// Gives so many bytes back, or all if it has fewer.
    pub(crate) fn shrink(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        self.bytes -= bytes;
        self.budget.0.used.fetch_sub(bytes, Relaxed);
    }
}

impl Drop for Buffers {
    fn drop(&mut self) {
        self.shrink(self.bytes);
    }
}

/// Returns how much memory this process may use: that of the machine, or less in a
/// container with a limit.
#[cfg(not(compio_sim))]
#[allow(clippy::disallowed_methods, reason = "the kernel has the limit in memory")]
pub fn memory() -> u64 {
    let info = rustix::system::sysinfo();
    let total = u64::from(info.mem_unit) * info.totalram as u64;
    // Where a container sees its own limit
    let limit = std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok();
    let limit = limit.and_then(|limit| limit.trim().parse().ok());
    limit.map_or(total, |limit: u64| limit.min(total))
}

/// The same in every simulation.
#[cfg(compio_sim)]
pub fn memory() -> u64 {
    4 << 30
}

#[cfg(test)]
#[path = "tests/buffer_budget.rs"]
mod tests;
