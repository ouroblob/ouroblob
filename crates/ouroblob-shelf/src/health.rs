use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

/// `ENFILE` and `EMFILE`: too many files are open, in the system or in this
/// process.
const TOO_MANY_FILES: [i32; 2] = [23, 24];

/// Whether the disk of a shelf has failed to take new data. Clones are the same:
/// everyone who writes to the shelf has one.
#[derive(Clone, Debug, Default)]
pub(crate) struct Health(Arc<AtomicBool>);

impl Health {
    pub(crate) fn failing(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// Notes why something couldn't be written, synced or created. Only errors
    /// of the disk count.
    pub(crate) fn note(&self, error: &io::Error) {
        if is_of_the_disk(error) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
}

/// Whether the disk is to blame, and not its fill level or this process.
fn is_of_the_disk(error: &io::Error) -> bool {
    use io::ErrorKind::*;
    let other = matches!(
        error.kind(),
        StorageFull | QuotaExceeded | FileTooLarge | OutOfMemory | Interrupted | WouldBlock
    );
    !other && !error.raw_os_error().is_some_and(|code| TOO_MANY_FILES.contains(&code))
}

#[cfg(test)]
#[path = "tests/health.rs"]
mod tests;
