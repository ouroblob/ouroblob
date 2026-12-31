use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::task::Poll;
use std::task::Waker;
use std::thread;

use bytes::Bytes;
use md5::Digest;
use md5::Md5;

/// So many bytes are hashed right where they come, as to give them to another thread would only
/// make a small object slower.
const INLINE: usize = 1 << 20;
/// Another thread gets at least so many bytes at once.
const STEP: usize = 256 << 10;
/// Once so many bytes wait for another thread, so does the body.
const MAX_WAITING: usize = 1 << 20;

/// The MD5 of a body, whose pieces come one after the other. That takes longer than anything else
/// that a gateway does with a large body, and can't be split, so other threads do it meanwhile.
#[derive(Debug, Default)]
pub(crate) struct BodyHash {
    /// That of the start, until another thread goes on with it.
    inline: Md5,
    length: usize,
    /// What the other thread gets next.
    step: Vec<Bytes>,
    step_length: usize,
    stream: Option<Arc<Mutex<Stream>>>,
}

/// What other threads have to hash of a body. Its lock is only held for a few steps.
#[derive(Debug, Default)]
struct Stream {
    /// Nobody has it but the thread that works on a step.
    hash: Md5,
    steps: VecDeque<Vec<Bytes>>,
    /// How many bytes aren't in the hash yet.
    waiting: usize,
    /// Whether a thread works on it, or will.
    is_queued: bool,
    waker: Option<Waker>,
}

/// The threads that hash, up to one for each core. They begin when there is something to do.
static WORKERS: Mutex<Workers> = Mutex::new(Workers { queue: VecDeque::new(), idle: 0, count: 0 });
static HAS_WORK: Condvar = Condvar::new();
/// How many there can be. To find out reads files of the system, so the server does it before it
/// has clients.
static MAX_WORKERS: OnceLock<usize> = OnceLock::new();

/// Returns how many threads can hash at the same time.
pub(crate) fn max_workers() -> usize {
    *MAX_WORKERS.get_or_init(|| thread::available_parallelism().map_or(1, usize::from))
}

#[derive(Debug)]
struct Workers {
    queue: VecDeque<Arc<Mutex<Stream>>>,
    idle: usize,
    count: usize,
}

impl BodyHash {
    /// Adds a piece. Waits while too many of those before it aren't hashed yet.
    pub(crate) async fn update(&mut self, data: &Bytes) {
        if self.stream.is_none() {
            self.inline.update(data);
            self.length += data.len();
            if self.length >= INLINE {
                let hash = std::mem::take(&mut self.inline);
                self.stream = Some(Arc::new(Mutex::new(Stream { hash, ..Stream::default() })));
            }
            return;
        }
        self.step.push(data.clone());
        self.step_length += data.len();
        if self.step_length >= STEP {
            self.until(MAX_WAITING).await;
            self.send();
        }
    }

    /// Returns the hash of all pieces, once it is there.
    pub(crate) async fn finish(mut self) -> [u8; 16] {
        if !self.step.is_empty() {
            self.send();
        }
        self.until(0).await;
        let hash = self.stream.map_or(self.inline, |stream| std::mem::take(&mut lock(&stream).hash));
        hash.finalize().into()
    }

    /// Waits until at most so many bytes aren't hashed yet.
    async fn until(&self, most: usize) {
        let Some(stream) = &self.stream else { return };
        poll_fn(|cx| {
            let mut stream = lock(stream);
            if stream.waiting <= most {
                return Poll::Ready(());
            }
            stream.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }

    /// Gives the next step to the other threads.
    fn send(&mut self) {
        let Some(shared) = &self.stream else { return };
        let mut stream = lock(shared);
        stream.steps.push_back(std::mem::take(&mut self.step));
        stream.waiting += std::mem::take(&mut self.step_length);
        if std::mem::replace(&mut stream.is_queued, true) {
            return;
        }
        drop(stream);
        let mut workers = lock(&WORKERS);
        workers.queue.push_back(shared.clone());
        if workers.idle < workers.queue.len() && workers.count < max_workers() {
            let started = thread::Builder::new().name("md5".to_owned()).spawn(|| {
                loop {
                    let mut workers = lock(&WORKERS);
                    let stream = loop {
                        if let Some(stream) = workers.queue.pop_front() {
                            break stream;
                        }
                        workers.idle += 1;
                        workers = HAS_WORK.wait(workers).unwrap_or_else(PoisonError::into_inner);
                        workers.idle -= 1;
                    };
                    drop(workers);
                    work(&stream);
                }
            });
            match started {
                Ok(_) => workers.count += 1,
                Err(error) => {
                    tracing::warn!(%error, "can't start a thread for MD5");
                    if workers.count == 0 {
                        // Slower, but right
                        let queue = std::mem::take(&mut workers.queue);
                        drop(workers);
                        queue.iter().for_each(work);
                        return;
                    }
                }
            }
        }
        drop(workers);
        HAS_WORK.notify_one();
    }
}

/// Hashes the next step of a body. If there are more, they come after those of others.
fn work(shared: &Arc<Mutex<Stream>>) {
    let mut stream = lock(shared);
    let Some(step) = stream.steps.pop_front() else { return };
    let mut hash = std::mem::take(&mut stream.hash);
    drop(stream);
    step.iter().for_each(|data| hash.update(data));
    let mut stream = lock(shared);
    stream.hash = hash;
    stream.waiting -= step.iter().map(Bytes::len).sum::<usize>();
    stream.is_queued = !stream.steps.is_empty();
    let (is_queued, waker) = (stream.is_queued, stream.waker.take());
    drop(stream);
    if is_queued {
        // This thread asks for more right away
        lock(&WORKERS).queue.push_back(shared.clone());
    }
    waker.into_iter().for_each(Waker::wake);
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing panics while it holds one
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[path = "tests/body_hash.rs"]
mod tests;
