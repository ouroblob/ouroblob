//! Many small reads and writes in one stream.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use compio::time::sleep;
use futures_channel::oneshot;
use futures_util::future::FutureExt;
use futures_util::future::LocalBoxFuture;
use futures_util::future::Shared;
use futures_util::stream::Stream;
use futures_util::stream::StreamExt;
use futures_util::task::AtomicWaker;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;
use ouroblob_metrics::Counter;
use ouroblob_proto::FIRST_LIMITS;
use ouroblob_proto::Failure;
use ouroblob_proto::Limits;
use ouroblob_proto::MAX_BATCH;
use ouroblob_proto::MAX_REQUESTS;
use ouroblob_proto::MAX_SMALL;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::ReadResponse;
use ouroblob_proto::Request;
use ouroblob_proto::Requests;
use ouroblob_proto::Response;
use ouroblob_proto::Responses;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::request::Kind;
use ouroblob_proto::response::Result as Outcome;
use ouroblob_types::crc32c;

use crate::slot::SlotReader;
use crate::slot::SlotWriter;
use crate::slot::stopping;

/// How many writes a slot does at the same time, and how many reads. The others wait here, and
/// the streams take turns.
const MAX_RUNNING: usize = 256;
/// How long a client has to end its stream once it knows that the node stops.
const CLOSE_WITHIN: Duration = Duration::from_secs(5);
/// About what an answer has besides its data.
const OVERHEAD: usize = 48;

/// How many writes and how many reads were refused as the slot had no memory left for them.
pub(crate) static REFUSED: [Counter; 2] = [Counter::new(), Counter::new()];
/// The most memory that the writes of a slot have had, and its reads.
pub(crate) static MOST: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];

/// What the streams of a slot share.
#[derive(Debug)]
pub(crate) struct Exchanges {
    writer: Rc<SlotWriter>,
    reader: Rc<SlotReader>,
    /// For writes and for reads: neither waits for the other.
    lanes: [Lane; 2],
    /// How many bytes all writes of the slot may have, and as many all its reads. So whoever writes
    /// much keeps nobody from reading.
    limit: u64,
    used: [Cell<u64>; 2],
}

#[derive(Debug, Default)]
struct Lane {
    running: Cell<usize>,
    /// The streams that have a request that waits, each once. The first one is next.
    // Never borrowed while something is dropped
    ready: RefCell<VecDeque<Rc<Open>>>,
}

/// What is open in a stream. It is shared with those that work on it.
#[derive(Debug, Default)]
struct Open {
    /// The requests that haven't begun, for each lane.
    waiting: [RefCell<VecDeque<Job>>; 2],
    /// Whether the stream is among those that are ready.
    is_ready: [Cell<bool>; 2],
    /// The lanes and bytes of the requests that have begun, by their id. One that was cancelled, or whose
    /// stream has ended, isn't here any more, and gets no other answer.
    begun: RefCell<HashMap<u64, (usize, u64)>>,
    /// The answers that weren't sent yet.
    answers: RefCell<VecDeque<Answer>>,
    /// How many requests have no answer that was sent, and their bytes, for each lane.
    requests: [Cell<u32>; 2],
    bytes: [Cell<u64>; 2],
    /// Wakes the stream when there is an answer.
    waker: AtomicWaker,
}

#[derive(Debug)]
struct Job {
    id: u64,
    bytes: u64,
    work: Work,
    memory: Memory,
}

#[derive(Debug)]
enum Work {
    Write(WriteRequest),
    Read(ReadRequest),
}

#[derive(Debug)]
struct Answer {
    response: Response,
    /// The lane of the request.
    index: usize,
    /// What the request has counted with.
    bytes: u64,
    /// That of the data that was read.
    _memory: Option<Memory>,
}

/// Counts bytes in the memory of the slot until it is dropped.
#[derive(Debug)]
struct Memory {
    slot: Rc<Exchanges>,
    index: usize,
    bytes: u64,
}

impl Drop for Memory {
    fn drop(&mut self) {
        self.slot.used[self.index].update(|used| used - self.bytes);
    }
}

impl Exchanges {
    /// They have up to `memory` bytes.
    pub(crate) fn new(writer: Rc<SlotWriter>, reader: Rc<SlotReader>, memory: u64) -> Self {
        Self { writer, reader, lanes: Default::default(), limit: memory / 2, used: Default::default() }
    }

    /// Begins with requests that wait, unless enough are running.
    fn start(self: &Rc<Self>, index: usize) {
        let lane = &self.lanes[index];
        while lane.running.get() < MAX_RUNNING {
            let Some(first) = lane.next(index) else { return };
            lane.running.update(|running| running + 1);
            let slot = self.clone();
            // Nobody can cancel it: what has begun is only not answered any more. It goes on with
            // the next request, as long as there is one
            let work = async move {
                let mut next = Some(first);
                while let Some((open, Job { id, work, memory, .. })) = next {
                    match work {
                        Work::Write(chunk) => {
                            let written = slot.writer.answer(chunk).await;
                            drop(memory);
                            open.finish(id, written.map(Outcome::Written), None);
                        }
                        Work::Read(request) => {
                            let read = slot.reader.answer(request).await;
                            let read = read.map(|data| ReadResponse { crc32c: crc32c(&data), data });
                            open.finish(id, read.map(Outcome::Read), Some(memory));
                        }
                    }
                    next = slot.lanes[index].next(index);
                }
                slot.lanes[index].running.update(|running| running - 1);
            };
            compio::runtime::spawn(work).detach();
        }
    }
}

impl Lane {
    /// Takes the next request of the stream whose turn it is.
    fn next(&self, index: usize) -> Option<(Rc<Open>, Job)> {
        loop {
            let open = self.ready.borrow_mut().pop_front()?;
            let (job, has_more) = {
                let mut waiting = open.waiting[index].borrow_mut();
                (waiting.pop_front(), !waiting.is_empty())
            };
            open.is_ready[index].set(has_more);
            if has_more {
                self.ready.borrow_mut().push_back(open.clone());
            }
            // They may all have been cancelled
            if let Some(job) = job {
                open.begun.borrow_mut().insert(job.id, (index, job.bytes));
                return Some((open, job));
            }
        }
    }
}

impl Open {
    /// Answers a request that has begun, unless it has its answer already.
    fn finish(&self, id: u64, result: Result<Outcome, Status>, memory: Option<Memory>) {
        let begun = self.begun.borrow_mut().remove(&id);
        if let Some(counted) = begun {
            self.answer(id, counted, result, memory);
        }
    }

    /// `index` and `bytes` are what the request has counted with.
    fn answer(
        &self,
        id: u64,
        (index, bytes): (usize, u64),
        result: Result<Outcome, Status>,
        memory: Option<Memory>,
    ) {
        let result = result.unwrap_or_else(|status| {
            // The numbers of the codes are those of the protocol
            let code = u32::try_from(i32::from(status.code())).unwrap_or_default();
            Outcome::Failure(Failure { code, message: status.message().to_owned() })
        });
        let response = Response { id, result: Some(result) };
        self.answers.borrow_mut().push_back(Answer { response, index, bytes, _memory: memory });
        self.waker.wake();
    }

    /// Answers a request that has no answer yet, as nobody waits for it any more.
    fn cancel(&self, id: u64) {
        let begun = self.begun.borrow_mut().remove(&id);
        let counted = begun.or_else(|| {
            self.waiting.iter().enumerate().find_map(|(index, waiting)| {
                let mut waiting = waiting.borrow_mut();
                // They have the order of their ids
                let at = waiting.binary_search_by_key(&id, |job| job.id).ok()?;
                Some((index, waiting.remove(at)?.bytes))
            })
        });
        if let Some(counted) = counted {
            self.answer(id, counted, Err(Status::cancelled("it was cancelled")), None);
        }
    }
}

/// The answers to one stream of requests. It also reads these, so that a client that doesn't
/// take its answers can't send more for ever.
pub(crate) struct Exchange {
    /// None once the client has sent all.
    requests: Option<Streaming<Requests>>,
    open: Rc<Open>,
    slot: Rc<Exchanges>,
    limits: Limits,
    /// What the client must hear with the next answers.
    news: Responses,
    /// The id of the last request.
    last: Option<u64>,
    /// Is done once the slot stops.
    stopped: Shared<oneshot::Receiver<()>>,
    /// Is done when the client has had enough time since then.
    closing: Option<LocalBoxFuture<'static, ()>>,
    /// Whether it has ended with an error.
    has_failed: bool,
}

impl Exchange {
    pub(crate) fn new(
        requests: Streaming<Requests>,
        slot: Rc<Exchanges>,
        stopped: Shared<oneshot::Receiver<()>>,
    ) -> Self {
        let limits = Limits { bytes: FIRST_LIMITS.bytes.min(slot.limit), ..FIRST_LIMITS };
        let news = Responses { limits: (limits != FIRST_LIMITS).then_some(limits), ..Responses::default() };
        let (last, closing) = (None, None);
        let open = Rc::default();
        Self { requests: Some(requests), open, slot, limits, news, last, stopped, closing, has_failed: false }
    }

    /// Takes one request. An error ends the stream.
    fn take(&mut self, request: Request) -> Result<(), Status> {
        let (id, kind) = (request.id, request.kind);
        if let Some(Kind::Cancel(_)) = kind {
            self.open.cancel(id);
            return Ok(());
        }
        if self.last.is_some_and(|last| id <= last) {
            return Err(Status::invalid_argument(format!("request {id} comes after one with a higher id")));
        }
        self.last = Some(id);

        // One that is wrong counts with the writes
        let lane = usize::from(matches!(kind, Some(Kind::Read(_))));
        let small = 1..=MAX_SMALL as u64;
        // What is wrong with it, or else what to do, and how much it counts
        let checked = match kind {
            Some(Kind::Write(chunk)) if chunk.announced != 0 || chunk.data.len() > MAX_SMALL => {
                Err(Status::invalid_argument("it is no small chunk"))
            }
            Some(Kind::Write(chunk)) => {
                let bytes = (chunk.data.len() + chunk.owner.len()) as u64;
                Ok((Work::Write(chunk), bytes))
            }
            Some(Kind::Read(read)) if !small.contains(&read.length) => {
                Err(Status::invalid_argument("it doesn't ask for a small number of bytes"))
            }
            Some(Kind::Read(read)) => Ok((Work::Read(read), read.length)),
            Some(Kind::Cancel(_)) | None => {
                Err(Status::unimplemented("this version doesn't know such a request"))
            }
        };
        let open = &self.open;
        let checked = checked.and_then(|(work, bytes)| {
            let used = self.slot.used[lane].get();
            if open.requests[lane].get() >= self.limits.requests
                || open.bytes[lane].get() + bytes > self.limits.bytes
            {
                return Err(Status::aborted("the stream has too much open"));
            }
            if used > 0 && used + bytes > self.slot.limit {
                REFUSED[lane].add(1);
                return Err(Status::aborted("the node has too much to do"));
            }
            MOST[lane].fetch_max(used + bytes, Ordering::Relaxed);
            Ok((work, bytes))
        });
        open.requests[lane].update(|requests| requests + 1);
        match checked {
            Ok((work, bytes)) => {
                open.bytes[lane].update(|open| open + bytes);
                self.slot.used[lane].update(|used| used + bytes);
                let memory = Memory { slot: self.slot.clone(), index: lane, bytes };
                open.waiting[lane].borrow_mut().push_back(Job { id, bytes, work, memory });
                if !open.is_ready[lane].replace(true) {
                    self.slot.lanes[lane].ready.borrow_mut().push_back(open.clone());
                }
            }
            Err(status) => open.answer(id, (lane, 0), Err(status), None),
        }
        Ok(())
    }

    /// Returns all answers that are there, as far as they fit into one message.
    fn batch(&mut self) -> Option<Responses> {
        let mut message = std::mem::take(&mut self.news);
        let mut size = 0;
        while size < MAX_BATCH {
            let Some(answer) = self.open.answers.borrow_mut().pop_front() else { break };
            self.open.requests[answer.index].update(|requests| requests - 1);
            self.open.bytes[answer.index].update(|bytes| bytes - answer.bytes);
            size += OVERHEAD;
            if let Some(Outcome::Read(read)) = &answer.response.result {
                size += read.data.len();
            }
            message.responses.push(answer.response);
        }
        (message != Responses::default()).then_some(message)
    }

    fn fail(&mut self, status: Status) -> Poll<Option<Result<Responses, Status>>> {
        self.has_failed = true;
        Poll::Ready(Some(Err(status)))
    }
}

impl Stream for Exchange {
    type Item = Result<Responses, Status>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.has_failed {
            return Poll::Ready(None);
        }
        this.open.waker.register(context.waker());

        // Those that are too many have an answer already. If even these aren't taken, the client
        // has to wait
        while this.open.requests.iter().all(|requests| requests.get() < 2 * this.limits.requests)
            && let Some(requests) = &mut this.requests
        {
            match requests.poll_next_unpin(context) {
                Poll::Ready(Some(Ok(message))) => {
                    if message.requests.len() > MAX_REQUESTS {
                        return this.fail(Status::invalid_argument("a message has too many requests"));
                    }
                    for request in message.requests {
                        if let Err(status) = this.take(request) {
                            return this.fail(status);
                        }
                    }
                }
                Poll::Ready(Some(Err(status))) => return this.fail(status),
                Poll::Ready(None) => this.requests = None,
                Poll::Pending => break,
            }
        }
        (0..this.slot.lanes.len()).for_each(|index| this.slot.start(index));

        if this.closing.is_none() && this.stopped.poll_unpin(context).is_ready() {
            this.news.closing = true;
            this.closing = Some(sleep(CLOSE_WITHIN).boxed_local());
        }
        if this.closing.as_mut().is_some_and(|closing| closing.poll_unpin(context).is_ready()) {
            return this.fail(stopping());
        }
        if let Some(message) = this.batch() {
            return Poll::Ready(Some(Ok(message)));
        }
        let is_over =
            this.requests.is_none() && this.open.requests.iter().all(|requests| requests.get() == 0);
        if is_over { Poll::Ready(None) } else { Poll::Pending }
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        // What has begun goes on, and finds nobody who waits for it
        self.open.begun.take();
        self.open.answers.take();
        self.open.waiting.iter().for_each(|waiting| drop(waiting.take()));
    }
}
