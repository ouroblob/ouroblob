use std::cell::Cell;
use std::time::Duration;
use std::time::Instant;

/// Keeps what is read below a number of bytes per second.
#[derive(Debug)]
pub(crate) struct Rate {
    per_second: u64,
    /// When all that was taken so far has had its time.
    done: Cell<Instant>,
}

impl Rate {
    pub(crate) fn new(per_second: u64) -> Self {
        Self { per_second: per_second.max(1), done: Cell::new(Instant::now()) }
    }

    /// Waits until as many bytes may be read, after those that were taken before.
    pub(crate) async fn take(&self, bytes: u64) {
        let start = self.done.get().max(Instant::now());
        self.done.set(start + Duration::from_secs_f64(bytes as f64 / self.per_second as f64));
        let wait = start.saturating_duration_since(Instant::now());
        if !wait.is_zero() {
            compio::time::sleep(wait).await;
        }
    }
}

#[cfg(all(test, compio_sim))]
#[path = "tests/rate.rs"]
mod tests;
