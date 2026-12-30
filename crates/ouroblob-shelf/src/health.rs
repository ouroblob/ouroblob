use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

/// `ENFILE` and `EMFILE`: too many files are open, in the system or in this
/// process.
const TOO_MANY_FILES: [i32; 2] = [23, 24];

/// Whether a shelf has failed to take new data. Clones are the same: everyone
/// who writes to the shelf has one.
#[derive(Clone, Debug, Default)]
pub(crate) struct Health(Arc<Flags>);

#[derive(Debug, Default)]
struct Flags {
    failing: AtomicBool,
    full: AtomicBool,
}

impl Health {
    /// Whether there was an error of the disk.
    pub(crate) fn failing(&self) -> bool {
        self.0.failing.load(Ordering::Relaxed)
    }

    /// Whether there was no room for something.
    pub(crate) fn full(&self) -> bool {
        self.0.full.load(Ordering::Relaxed)
    }

    /// Notes that the disk may have lost something, whatever the error was.
    pub(crate) fn fail(&self) {
        self.0.failing.store(true, Ordering::Relaxed);
    }

    /// Notes that there is room again.
    pub(crate) fn clear_full(&self) {
        self.0.full.store(false, Ordering::Relaxed);
    }

    /// Notes why something couldn't be written, synced or created.
    pub(crate) fn note(&self, error: &io::Error) {
        if is_no_room(error) {
            self.0.full.store(true, Ordering::Relaxed);
        } else if is_of_the_disk(error) {
            self.0.failing.store(true, Ordering::Relaxed);
        }
    }
}

/// Whether the file system or a quota has no room: for data, for more files, or
/// for what the file system itself needs.
pub(crate) fn is_no_room(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded)
}

/// Whether the disk is to blame for an error that isn't about room, and not this
/// process.
fn is_of_the_disk(error: &io::Error) -> bool {
    use io::ErrorKind::*;
    let other = matches!(error.kind(), FileTooLarge | OutOfMemory | Interrupted | WouldBlock);
    !other && !error.raw_os_error().is_some_and(|code| TOO_MANY_FILES.contains(&code))
}

#[cfg(test)]
#[path = "tests/health.rs"]
mod tests;
