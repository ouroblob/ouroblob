use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

/// How long it may take at most to write an object or a part, or to move a chunk, from the
/// first chunk until the catalog lists it. What is written and that nothing refers to is
/// deleted later: only volumes that are at least twice as old as this may be.
pub const MAX_WRITE_TIME: Duration = Duration::from_secs(12 * 60 * 60);

/// Measures how long something takes, also if the machine sleeps meanwhile or its clock
/// is set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stopwatch {
    /// It stands still while the machine sleeps.
    started: Instant,
    /// Somebody may set it.
    started_at: SystemTime,
}

impl Stopwatch {
    /// Starts to measure.
    pub fn start() -> Self {
        Self { started: Instant::now(), started_at: SystemTime::now() }
    }

    /// Returns how long ago it was started. It is too much if the clock was set forward.
    pub fn elapsed(&self) -> Duration {
        self.started.elapsed().max(self.started_at.elapsed().unwrap_or_default())
    }

    /// Makes one that was started so long ago by the clock.
    pub fn started_before(ago: Duration) -> Self {
        let started_at = SystemTime::now().checked_sub(ago).unwrap_or(SystemTime::UNIX_EPOCH);
        Self { started_at, ..Self::start() }
    }
}

#[cfg(test)]
#[path = "tests/time.rs"]
mod tests;
