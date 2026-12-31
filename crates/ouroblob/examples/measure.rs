//! Measures how fast a cluster stores values and journals, and gives them back. `tests/perf/values.sh`
//! starts one and runs this with all sizes; by hand it is
//!
//! ```sh
//! cargo run --release -p ouroblob --example measure -- <oxia> <put|get|journal> [name=number...]
//! ```
//!
//! The names are `size` (bytes of a value or record), `at_once` (requests), `threads` (each with a
//! client of its own), `seconds`, `warm_up` (seconds before that), `keys` (values that `get` reads
//! from), `pid`, more than once, for each process of the cluster on this machine, and `streams`: with
//! 1, small values take a stream of their own as before 0.3.0, and not one with others.
//!
//! It prints a line with tabs for each kind of request: the kind, size, at once, threads, requests
//! per second, MiB per second, then in milliseconds the 50th, 99th and 99.9th percentile and the
//! longest, how many were refused as the nodes had too much to do, how many had another error, how
//! many were measured, and the microseconds of CPU per request in this process and in those of
//! `pid`. What it has written stays in the cluster.

#![allow(clippy::disallowed_methods, reason = "it is no part of a cluster")]

use std::cell::RefCell;
use std::fs;
use std::process::exit;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::runtime::Runtime;
use compio::time::sleep;
use compio::time::timeout;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::join_all;
use futures_util::stream;
use ouroblob::Builder;
use ouroblob::Error;
use ouroblob::Ouroblob;
use ouroblob::Sequence;

/// How many different values a request of `put` writes, one after the other.
const PUT_KEYS: u64 = 1000;
/// Values start at any of so many places in the same random data, so that they differ.
const PLACES: usize = 4096;
/// How long the reader of a journal may take for what is left at the end.
const LAST_RECORDS: Duration = Duration::from_secs(30);
/// What a request waits after an error, before the next one.
const PAUSE: Duration = Duration::from_millis(10);

#[derive(Clone, Debug)]
struct Options {
    oxia: String,
    size: usize,
    at_once: usize,
    threads: usize,
    seconds: u64,
    warm_up: u64,
    keys: u64,
    pids: Vec<u64>,
    over_streams: bool,
    /// Tells the keys of this run from those of others.
    run: String,
}

/// What all threads of a run share.
#[derive(Clone)]
struct Run {
    options: Options,
    builder: Builder,
    data: Bytes,
    begin: Arc<Barrier>,
    is_over: Arc<AtomicBool>,
}

/// When each request ended, and how long it took, in the order of their ends.
#[derive(Default)]
struct Measured {
    done: Vec<(Instant, Duration)>,
    refused: Vec<Instant>,
    failed: Vec<Instant>,
}

fn main() {
    // The others would wait for ever for a thread that has ended
    let tell = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        tell(panic);
        exit(1);
    }));
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [oxia, kind, numbers @ ..] = &args[..] else { usage("the address of Oxia and the kind are missing") };
    let mut options = Options {
        oxia: oxia.clone(),
        size: 4096,
        at_once: 1,
        threads: 0,
        seconds: 10,
        warm_up: 2,
        keys: 0,
        pids: Vec::new(),
        over_streams: false,
        run: format!("{:016x}", fastrand::u64(..)),
    };
    for text in numbers {
        let number =
            text.split_once('=').and_then(|(name, number)| Some((name, number.parse::<u64>().ok()?)));
        let Some((name, number)) = number else { usage(&format!("{text} isn't a name and a number")) };
        match name {
            "size" => options.size = number as usize,
            "at_once" => options.at_once = number.max(1) as usize,
            "threads" => options.threads = number as usize,
            "seconds" => options.seconds = number.max(1),
            "warm_up" => options.warm_up = number,
            "keys" => options.keys = number,
            "pid" => options.pids.push(number),
            "streams" => options.over_streams = number != 0,
            _ => usage(&format!("there is no {name}")),
        }
    }
    if options.threads == 0 {
        options.threads = thread::available_parallelism().map_or(1, |cores| cores.get() / 2);
    }
    options.threads = options.threads.clamp(1, options.at_once);
    if options.keys == 0 {
        // As much as fits into the memory of a small machine
        options.keys = (256 << 20) / options.size.max(1) as u64;
        options.keys = options.keys.clamp(8, 10_000);
    }
    let builder = Ouroblob::builder();
    let run = Run {
        begin: Arc::new(Barrier::new(options.threads + 1)),
        is_over: Arc::default(),
        builder: if options.over_streams { builder.small_over_streams() } else { builder },
        data: (0..options.size + PLACES).map(|_| fastrand::u8(..)).collect::<Vec<_>>().into(),
        options,
    };
    match kind.as_str() {
        "put" => measure(&run, "put", put),
        "get" => {
            block_on(prepare(&run));
            measure(&run, "get", get);
        }
        "journal" => measure_journal(&run),
        _ => usage(&format!("{kind} can't be measured")),
    }
}

fn usage(reason: &str) -> ! {
    eprintln!("{reason}\nusage: measure <oxia> <put|get|journal> [name=number...]");
    exit(2);
}

fn block_on<T>(work: impl Future<Output = T>) -> T {
    Runtime::new().expect("a runtime").block_on(work)
}

impl Run {
    async fn connect(&self) -> Ouroblob {
        self.builder.clone().connect(&self.options.oxia).await.expect("connects")
    }

    /// Returns the data of a value. All of them share their memory.
    fn value(&self, number: u64) -> Bytes {
        let start = number as usize % PLACES;
        self.data.slice(start..start + self.options.size)
    }

    /// Returns how many of all requests a thread has.
    fn at_once(&self, thread: usize) -> usize {
        let Options { at_once, threads, .. } = self.options;
        at_once / threads + usize::from(thread < at_once % threads)
    }
}

/// Runs a kind of request on all threads, and prints how fast it was. `request` does one of them,
/// with a number that no other one has.
fn measure(
    run: &Run,
    kind: &str,
    request: impl AsyncFn(&Run, &Ouroblob, u64) -> ouroblob::Result<()> + Copy + Send + 'static,
) {
    let threads: Vec<_> = (0..run.options.threads)
        .map(|thread| {
            let run = run.clone();
            thread::spawn(move || block_on(work(&run, thread, request)))
        })
        .collect();
    run.begin.wait();
    let (from, cpu) = watch(run);
    let measured = threads.into_iter().map(|thread| thread.join().expect("doesn't panic")).collect();
    print(run, kind, from, cpu, measured);
}

/// Waits until the time is over that counts. Returns when it began, and the CPU time that this process
/// and the others took in it.
fn watch(run: &Run) -> (Instant, [Duration; 2]) {
    let used = || [cpu_time(&[u64::from(std::process::id())]), cpu_time(&run.options.pids)];
    thread::sleep(Duration::from_secs(run.options.warm_up));
    let (from, before) = (Instant::now(), used());
    thread::sleep(Duration::from_secs(run.options.seconds));
    let after = used();
    run.is_over.store(true, Relaxed);
    (from, [0, 1].map(|index| after[index].saturating_sub(before[index])))
}

/// Returns the CPU time that these processes took so far. One that is gone has none.
fn cpu_time(pids: &[u64]) -> Duration {
    let ticks = pids.iter().filter_map(|pid| {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // The name can have spaces. After it are the times in the system and outside as 12th and 13th
        let numbers = stat.rsplit_once(')')?.1.split_whitespace().skip(11).take(2);
        numbers.map(|ticks| ticks.parse::<u64>().ok()).sum::<Option<u64>>()
    });
    // Linux always counts in hundredths of a second here
    Duration::from_millis(10 * ticks.sum::<u64>())
}

/// Does requests all the time on this thread, as many at once as it has.
async fn work(
    run: &Run,
    thread: usize,
    request: impl AsyncFn(&Run, &Ouroblob, u64) -> ouroblob::Result<()>,
) -> Measured {
    let ouroblob = run.connect().await;
    // So that the first ones don't wait for all connections
    _ = ouroblob.get("measure/nothing").await;
    run.begin.wait();
    let measured = RefCell::new(Measured::default());
    let mine = run.at_once(thread) as u64;
    join_all((0..mine).map(async |task| {
        let mut number = (thread as u64) << 48 | task << 32;
        while !run.is_over.load(Relaxed) {
            let start = Instant::now();
            let result = request(run, &ouroblob, number).await;
            measured.borrow_mut().note(start, &result);
            if result.is_err() {
                sleep(PAUSE).await;
            }
            number += 1;
        }
    }))
    .await;
    _ = ouroblob.close().await;
    measured.into_inner()
}

impl Measured {
    fn note<T>(&mut self, start: Instant, result: &ouroblob::Result<T>) {
        let end = Instant::now();
        match result {
            Ok(_) => self.done.push((end, end - start)),
            Err(Error::Unavailable(reason)) => {
                if self.refused.is_empty() {
                    eprintln!("the first one that was refused: {reason}");
                }
                self.refused.push(end);
            }
            Err(error) => {
                if self.failed.is_empty() {
                    eprintln!("the first error: {error}");
                }
                self.failed.push(end);
            }
        }
    }
}

async fn put(run: &Run, ouroblob: &Ouroblob, number: u64) -> ouroblob::Result<()> {
    let key = format!("measure/{}/{:x}/{}", run.options.run, number >> 32, number % PUT_KEYS);
    ouroblob.put(key, run.value(number)).await.map(drop)
}

/// Writes the values that `get` reads.
async fn prepare(run: &Run) {
    let ouroblob = run.connect().await;
    let put = |number| {
        let key = format!("measure/{}/{number}", run.options.run);
        let put = ouroblob.put(key, run.value(number));
        async move { put.await.map(drop) }
    };
    let puts = stream::iter(0..run.options.keys).map(put).buffer_unordered(16);
    puts.try_collect::<()>().await.expect("the values can be written");
    ouroblob.close().await.expect("closes");
}

async fn get(run: &Run, ouroblob: &Ouroblob, _number: u64) -> ouroblob::Result<()> {
    let key = format!("measure/{}/{}", run.options.run, fastrand::u64(..run.options.keys));
    let found = ouroblob.get(key).await?.expect("it was written");
    let length = found.value.try_fold(0, async |length, bytes| Ok(length + bytes.len())).await?;
    assert_eq!(length, run.options.size, "all of the value comes");
    Ok(())
}

/// Appends to a journal, and follows it with another client. Each record has the time when it was
/// given to `append`.
fn measure_journal(run: &Run) {
    let mut run = run.clone();
    run.options.size = run.options.size.max(size_of::<u64>());
    let (begin, appended) = (Instant::now(), Arc::<AtomicU64>::default());
    let is_done = Arc::<AtomicBool>::default();
    let reader = {
        let (run, appended, is_done) = (run.clone(), appended.clone(), is_done.clone());
        thread::spawn(move || block_on(follow(&run, begin, &appended, &is_done)))
    };
    let append = {
        let appended = appended.clone();
        move |run: &Run, ouroblob: &Ouroblob, number: u64| {
            let journal = ouroblob.journal(format!("measure-{}", run.options.run));
            let mut record = run.value(number).to_vec();
            let now = u64::try_from(begin.elapsed().as_nanos()).expect("it doesn't take centuries");
            record[..size_of::<u64>()].copy_from_slice(&now.to_le_bytes());
            let append = journal.append(record);
            let appended = appended.clone();
            async move {
                append.await?;
                appended.fetch_add(1, Relaxed);
                Ok(())
            }
        }
    };
    let threads: Vec<_> = (0..run.options.threads)
        .map(|thread| {
            let (run, append) = (run.clone(), append.clone());
            thread::spawn(move || block_on(work(&run, thread, append)))
        })
        .collect();
    run.begin.wait();
    let (from, cpu) = watch(&run);
    let measured = threads.into_iter().map(|thread| thread.join().expect("doesn't panic")).collect();
    is_done.store(true, Relaxed);
    let followed = reader.join().expect("doesn't panic");
    print(&run, "append", from, cpu, measured);
    print(&run, "follow", from, cpu, vec![followed]);
}

/// Reads a journal from its start until it has all that was appended. The time of a record is that
/// from `append` until it is here.
async fn follow(run: &Run, begin: Instant, appended: &AtomicU64, is_done: &AtomicBool) -> Measured {
    let ouroblob = run.connect().await;
    let mut entries = ouroblob.journal(format!("measure-{}", run.options.run)).follow(Sequence::START);
    let measured = Rc::new(RefCell::new(Measured::default()));
    let mut end = None;
    loop {
        if is_done.load(Relaxed) {
            let count = measured.borrow().done.len() as u64;
            if count >= appended.load(Relaxed) {
                break;
            }
            let end = *end.get_or_insert_with(|| Instant::now() + LAST_RECORDS);
            if Instant::now() >= end {
                eprintln!("the reader has {count} records of {}", appended.load(Relaxed));
                break;
            }
        }
        // It looks again from time to time whether that was all
        let Ok(entry) = timeout(Duration::from_millis(100), entries.next()).await else { continue };
        let entry = entry.expect("it doesn't end").expect("the journal can be read");
        let (time, _) = entry.value.split_first_chunk().expect("each record begins with its time");
        let now = Instant::now();
        let took = (now - begin).saturating_sub(Duration::from_nanos(u64::from_le_bytes(*time)));
        measured.borrow_mut().done.push((now, took));
    }
    drop(entries);
    _ = ouroblob.close().await;
    measured.take()
}

fn print(run: &Run, kind: &str, from: Instant, cpu: [Duration; 2], measured: Vec<Measured>) {
    let Options { size, at_once, threads, seconds, .. } = run.options;
    let until = from + Duration::from_secs(seconds);
    let counts = |end: &Instant| (from..until).contains(end);
    let count = |ends: fn(&Measured) -> &[Instant]| -> usize {
        measured.iter().map(|of_thread| ends(of_thread).iter().filter(|end| counts(end)).count()).sum()
    };
    let (refused, failed) = (count(|of_thread| &of_thread.refused), count(|of_thread| &of_thread.failed));
    let done = measured.iter().flat_map(|of_thread| &of_thread.done).filter(|(end, _)| counts(end));
    let mut times: Vec<_> = done.map(|(_, took)| *took).collect();
    times.sort_unstable();
    let milliseconds = |part: f64| {
        let at = (times.len() as f64 * part).ceil() as usize;
        times.get(at.max(1) - 1).map_or("-".to_owned(), |took| format!("{:.3}", took.as_secs_f64() * 1e3))
    };
    let rate = times.len() as f64 / seconds as f64;
    let per_request = |used: Duration| match times.len() {
        0 => "-".to_owned(),
        count => format!("{:.1}", used.as_secs_f64() * 1e6 / count as f64),
    };
    println!(
        "{kind}\t{size}\t{at_once}\t{threads}\t{rate:.1}\t{:.2}\t{}\t{}\t{}\t{}\t{refused}\t{failed}\t{}\t{}\t{}",
        rate * size as f64 / f64::from(1 << 20),
        milliseconds(0.5),
        milliseconds(0.99),
        milliseconds(0.999),
        milliseconds(1.0),
        times.len(),
        per_request(cpu[0]),
        per_request(cpu[1]),
    );
}
