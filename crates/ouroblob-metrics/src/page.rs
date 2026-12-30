use std::fmt::Write;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

/// Counts something, on any thread.
#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

impl Counter {
    /// Starts at zero.
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    /// Adds so many.
    pub fn add(&self, count: u64) {
        self.0.fetch_add(count, Ordering::Relaxed);
    }

    /// Returns how many there are.
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// The upper ends of the buckets of a [`Histogram`], in microseconds: from what the page cache
/// takes to what a client no longer waits for.
const BOUNDS: [u64; 14] = [
    100, 250, 500, 1000, 2500, 5000, 10_000, 25_000, 50_000, 100_000, 250_000, 1_000_000, 5_000_000,
    30_000_000,
];

/// Counts how long something takes, on any thread.
#[derive(Debug)]
pub struct Histogram {
    /// How many took no longer than each bound, but longer than the one before. The last one
    /// has the rest.
    buckets: [Counter; BOUNDS.len() + 1],
    micros: Counter,
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

impl Histogram {
    /// Starts with nothing.
    pub const fn new() -> Self {
        Self { buckets: [const { Counter::new() }; BOUNDS.len() + 1], micros: Counter::new() }
    }

    /// Adds one that took so long.
    pub fn add(&self, took: Duration) {
        let micros = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.buckets[BOUNDS.partition_point(|bound| *bound < micros)].add(1);
        self.micros.add(micros);
    }
}

/// How a call has ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// It has done what it should.
    Done,
    /// It asked for what isn't there, or isn't allowed: nothing is wrong here.
    Refused,
    /// It couldn't be done.
    Failed,
}

/// Counts the calls of one kind: how they end, and how long they take.
#[derive(Debug, Default)]
pub struct Calls {
    done: Counter,
    refused: Counter,
    failed: Counter,
    took: Histogram,
}

impl Calls {
    /// Starts with none.
    pub const fn new() -> Self {
        Self { done: Counter::new(), refused: Counter::new(), failed: Counter::new(), took: Histogram::new() }
    }

    /// Adds one that began then and ends now.
    pub fn add(&self, since: Instant, verdict: Verdict) {
        match verdict {
            Verdict::Done => self.done.add(1),
            Verdict::Refused => self.refused.add(1),
            Verdict::Failed => self.failed.add(1),
        }
        self.took.add(since.elapsed());
    }
}

/// What Prometheus reads: families of values, in its text format.
#[derive(Debug, Default)]
pub struct Page(String);

impl Page {
    /// Returns what was written to it.
    pub fn into_text(self) -> String {
        self.0
    }

    /// Writes numbers that only go up, each with its labels, such as `kind="read"`.
    pub fn counter<'a>(&mut self, name: &str, help: &str, values: impl IntoIterator<Item = (&'a str, u64)>) {
        self.head(name, "counter", help);
        for (labels, value) in values {
            self.line(name, labels, value as f64);
        }
    }

    /// Writes numbers that go up and down, each with its labels.
    pub fn gauge(&mut self, name: &str, help: &str, values: impl IntoIterator<Item = (String, f64)>) {
        self.head(name, "gauge", help);
        for (labels, value) in values {
            self.line(name, &labels, value);
        }
    }

    /// Writes how the calls of each kind have ended, as `<name>_total`, and how long they took,
    /// as `<name>_seconds`.
    pub fn calls(&mut self, name: &str, help: &str, kinds: &[(&str, &Calls)]) {
        let total = format!("{name}_total");
        self.head(&total, "counter", help);
        for (kind, calls) in kinds {
            for (result, count) in
                [("done", &calls.done), ("refused", &calls.refused), ("failed", &calls.failed)]
            {
                let labels = format!("kind=\"{kind}\",result=\"{result}\"");
                self.line(&total, &labels, count.get() as f64);
            }
        }
        let kinds = kinds.iter().map(|(kind, calls)| (format!("kind=\"{kind}\""), &calls.took));
        self.histogram(&format!("{name}_seconds"), "How long they took.", kinds);
    }

    /// Writes how long things took, each with its labels.
    pub fn histogram<'a>(
        &mut self,
        name: &str,
        help: &str,
        values: impl IntoIterator<Item = (String, &'a Histogram)>,
    ) {
        self.head(name, "histogram", help);
        for (labels, histogram) in values {
            let comma = if labels.is_empty() { "" } else { "," };
            let mut count = 0;
            for (index, bucket) in histogram.buckets.iter().enumerate() {
                count += bucket.get();
                let bound = BOUNDS.get(index).map(|micros| (*micros as f64 / 1e6).to_string());
                let bound = bound.as_deref().unwrap_or("+Inf");
                self.line(&format!("{name}_bucket"), &format!("{labels}{comma}le=\"{bound}\""), count as f64);
            }
            self.line(&format!("{name}_sum"), &labels, histogram.micros.get() as f64 / 1e6);
            self.line(&format!("{name}_count"), &labels, count as f64);
        }
    }

    fn head(&mut self, name: &str, kind: &str, help: &str) {
        writeln!(self.0, "# HELP {name} {help}\n# TYPE {name} {kind}").expect("a string takes all");
    }

    fn line(&mut self, name: &str, labels: &str, value: f64) {
        let labels = if labels.is_empty() { String::new() } else { format!("{{{labels}}}") };
        writeln!(self.0, "{name}{labels} {value}").expect("a string takes all");
    }

    /// Returns a label with any text as its value.
    pub fn label(name: &str, value: &str) -> String {
        let value = value.replace('\\', r"\\").replace('"', "\\\"").replace('\n', r"\n");
        format!("{name}=\"{value}\"")
    }
}

#[cfg(test)]
#[path = "tests/page.rs"]
mod tests;
