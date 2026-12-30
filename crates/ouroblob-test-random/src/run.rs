use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use crate::Random;
use crate::memory;

/// How long one input may take, on a slow machine too.
const PATIENCE: Duration = Duration::from_secs(60);

/// Prints how to run a test again when it fails.
struct Report(Arc<AtomicU64>);

impl Drop for Report {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!("this was with OUROBLOB_RANDOM_SEED={}", self.0.load(Ordering::Relaxed));
        }
        // It is over
        self.0.store(u64::MAX, Ordering::Relaxed);
    }
}

/// Runs a test for a second, or for `OUROBLOB_RANDOM_SECONDS`, each time with the next
/// seed. They start with 0 or with `OUROBLOB_RANDOM_SEED`.
///
/// # Panics
///
/// When the test does, or if one input makes this thread allocate more than `most_bytes`. If
/// one never ends, the whole process does.
pub async fn run(most_bytes: usize, mut test: impl AsyncFnMut(&mut Random)) {
    let number = |name, default| {
        std::env::var(name).map_or(default, |value| value.parse().expect("the variable is a number"))
    };
    let end = Instant::now() + Duration::from_secs(number("OUROBLOB_RANDOM_SECONDS", 1));
    let first = number("OUROBLOB_RANDOM_SEED", 0);
    let seed = Arc::new(AtomicU64::new(first));
    let report = Report(seed.clone());
    thread::spawn(move || {
        let (mut last, mut since) = (first, Instant::now());
        while last != u64::MAX {
            thread::park_timeout(Duration::from_millis(500));
            let now = seed.load(Ordering::Relaxed);
            if now != last {
                (last, since) = (now, Instant::now());
            } else if since.elapsed() > PATIENCE {
                eprintln!("a test doesn't end with OUROBLOB_RANDOM_SEED={now}");
                std::process::abort();
            }
        }
    });
    let mut count = 0;
    while count == 0 || Instant::now() < end {
        let seed = first + count;
        report.0.store(seed, Ordering::Relaxed);
        let before = memory::start();
        test(&mut Random::new(seed)).await;
        let bytes = memory::most() - before;
        assert!(bytes <= most_bytes as i64, "{bytes} bytes were allocated");
        count += 1;
    }
    eprintln!("{count} random inputs");
}

#[cfg(test)]
#[path = "tests/run.rs"]
mod tests;
