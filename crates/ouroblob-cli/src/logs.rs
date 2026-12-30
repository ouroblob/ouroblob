use std::collections::VecDeque;
use std::env;
use std::future::poll_fn;
use std::io;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::task::Poll;
use std::time::Duration;

use compio::io::AsyncWrite;
use compio::io::AsyncWriteExt;
use futures_util::task::AtomicWaker;
use ouroblob_metrics::Counter;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::error::Error;

/// The most bytes that wait to be written. What comes on top of them is left out.
const MAX_WAITING: usize = 4 << 20;
/// How long the last lines may take when the program ends.
const PATIENCE: Duration = Duration::from_secs(1);

/// The lines of this process that aren't written yet.
static LINES: Lines = Lines::new();

/// How many lines were left out since the program has started.
static LEFT_OUT: Counter = Counter::new();

pub(crate) fn left_out() -> u64 {
    LEFT_OUT.get()
}

/// Lets the logs of the program go to stderr from now on: those that `RUST_LOG` asks for, such
/// as `info,ouroblob_node=debug`, or else from level info on. They wait until
/// [`write_while`] writes them.
pub(crate) fn init() -> Result<(), Error> {
    let filter = match env::var("RUST_LOG") {
        Ok(filter) if !filter.is_empty() => filter.parse().map_err(Error::LogFilter)?,
        _ => Targets::new()
            .with_default(LevelFilter::INFO)
            // The Oxia client warns at each of its attempts, and the node tells it once
            .with_target("oxia", LevelFilter::ERROR)
            // This warns when a session can't be closed, which nothing else tells
            .with_target("oxia::session_manager", LevelFilter::WARN),
    };
    let logs = tracing_subscriber::fmt::layer().with_writer(|| &LINES).log_internal_errors(false);
    tracing_subscriber::registry().with(filter).with(logs).init();
    Ok(())
}

/// Does some work, and writes the logs of all threads next to it.
pub(crate) async fn write_while<T>(work: impl Future<Output = T>) -> T {
    compio::runtime::spawn(LINES.write_to(compio::fs::stderr())).detach();
    let result = work.await;
    // Whoever reads them may be too slow, or gone
    let _ = compio::time::timeout(PATIENCE, LINES.written()).await;
    result
}

/// Lines that wait for the one who writes them, so that no thread has to wait for whoever
/// reads the logs.
#[derive(Debug)]
struct Lines {
    waiting: Mutex<Waiting>,
    /// Wakes who writes them.
    writer: AtomicWaker,
    /// Wakes who waits until all are written.
    done: AtomicWaker,
}

#[derive(Debug)]
struct Waiting {
    lines: VecDeque<Vec<u8>>,
    /// The bytes of all of them, and of those that are being written.
    bytes: usize,
    /// How many were left out since it was last told.
    left_out: u64,
}

impl Lines {
    const fn new() -> Self {
        let waiting = Waiting { lines: VecDeque::new(), bytes: 0, left_out: 0 };
        Self { waiting: Mutex::new(waiting), writer: AtomicWaker::new(), done: AtomicWaker::new() }
    }

    fn lock(&self) -> MutexGuard<'_, Waiting> {
        // Nothing in between can panic
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds what is written at once, unless too much waits already.
    fn push(&self, line: &[u8]) {
        let mut waiting = self.lock();
        if waiting.bytes + line.len() > MAX_WAITING {
            waiting.left_out += 1;
            LEFT_OUT.add(1);
            return;
        }
        waiting.bytes += line.len();
        waiting.lines.push_back(line.to_vec());
        drop(waiting);
        self.writer.wake();
    }

    /// Writes all lines, those that come later too. If one can't be written, it is left out.
    async fn write_to(&self, mut output: impl AsyncWrite) {
        loop {
            let (lines, left_out) = poll_fn(|context| {
                self.writer.register(context.waker());
                let mut waiting = self.lock();
                if waiting.lines.is_empty() {
                    return Poll::Pending;
                }
                let lines: Vec<u8> = waiting.lines.drain(..).flatten().collect();
                Poll::Ready((lines, std::mem::take(&mut waiting.left_out)))
            })
            .await;
            let bytes = lines.len();
            // Nobody can be told that stderr is gone
            let _ = output.write_all(lines).await;
            self.lock().bytes -= bytes;
            self.done.wake();
            if left_out > 0 {
                tracing::warn!(lines = left_out, "left out some logs, as nobody has read them in time");
            }
        }
    }

    /// Waits until all lines are written.
    async fn written(&self) {
        poll_fn(|context| {
            self.done.register(context.waker());
            if self.lock().bytes == 0 { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
    }
}

/// Each event comes as one write.
impl io::Write for &Lines {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        self.push(line);
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/logs.rs"]
mod tests;
